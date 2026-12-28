
import java.io.*;
import java.net.URI;
import java.util.*;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configurable;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.*;
import org.apache.hadoop.mapreduce.lib.output.*;
import org.apache.hadoop.mapreduce.lib.partition.HashPartitioner;
import org.apache.hadoop.util.GenericOptionsParser;

public class SkewJoin {

    // Input format: row_id,join_key,value
    static String[] parse(String line) {
        return line.split(",", -1);
    }

    static Set<String> heavyKeys(Configuration conf) {
        String raw = conf.get("bd13.heavy.keys", "");
        Set<String> result = new HashSet<>();
        if (!raw.trim().isEmpty()) {
            result.addAll(Arrays.asList(raw.split(",")));
        }
        return result;
    }

    static int saltCount(Configuration conf) {
        return conf.getInt("bd13.salt.buckets", 8);
    }

    // -------------------------------------------------
    // BROADCAST JOIN: Map-side join using distributed cache
    // -------------------------------------------------

    public static class BroadcastMapper
            extends Mapper<LongWritable, Text, Text, Text> {

        private Map<String, List<String>> tableB = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException {
            URI[] files = context.getCacheFiles();

            if (files == null || files.length == 0) {
                throw new IOException("Table B was not supplied through distributed cache");
            }

            Path cached = new Path(files[0].getPath());
            File file = new File(cached.getName());

            if (!file.exists()) {
                throw new IOException("Localized table B file not found: " + file);
            }

            try (BufferedReader reader = new BufferedReader(new FileReader(file))) {
                String line;
                boolean header = true;

                while ((line = reader.readLine()) != null) {
                    if (header) {
                        header = false;
                        continue;
                    }

                    String[] fields = parse(line);
                    if (fields.length < 3) continue;

                    String key = fields[1];
                    tableB.computeIfAbsent(key, k -> new ArrayList<>())
                          .add(fields[0] + "," + fields[2]);
                }
            }
        }

        @Override
        protected void map(LongWritable offset, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();
            if (line.startsWith("row_id,")) return;

            String[] fields = parse(line);
            if (fields.length < 3) return;

            String key = fields[1];
            List<String> matches = tableB.get(key);

            if (matches == null) return;

            for (String match : matches) {
                context.write(new Text(key),
                    new Text(fields[0] + "," + fields[2] + " | " + match));
            }
        }
    }

    // -------------------------------------------------
    // REDUCE-SIDE JOIN MAPPERS
    // -------------------------------------------------

    public static class AMapper
            extends Mapper<LongWritable, Text, Text, Text> {

        @Override
        protected void map(LongWritable offset, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();
            if (line.startsWith("row_id,")) return;

            String[] f = parse(line);
            if (f.length < 3) return;

            String key = f[1];
            String strategy = context.getConfiguration().get("bd13.strategy");
            Set<String> heavy = heavyKeys(context.getConfiguration());

            int salt = 0;

            if ("SALTING".equals(strategy)
                    || ("HYBRID".equals(strategy) && heavy.contains(key))) {
                salt = Math.floorMod(f[0].hashCode(), saltCount(context.getConfiguration()));
            }

            context.write(
                new Text(key + "#" + salt),
                new Text("A\t" + f[0] + "\t" + f[2])
            );
        }
    }

    public static class BMapper
            extends Mapper<LongWritable, Text, Text, Text> {

        @Override
        protected void map(LongWritable offset, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();
            if (line.startsWith("row_id,")) return;

            String[] f = parse(line);
            if (f.length < 3) return;

            String key = f[1];
            String strategy = context.getConfiguration().get("bd13.strategy");
            Set<String> heavy = heavyKeys(context.getConfiguration());

            boolean salted = "SALTING".equals(strategy)
                    || ("HYBRID".equals(strategy) && heavy.contains(key));

            int buckets = saltCount(context.getConfiguration());
            int copies = salted ? buckets : 1;

            for (int salt = 0; salt < copies; salt++) {
                context.write(
                    new Text(key + "#" + salt),
                    new Text("B\t" + f[0] + "\t" + f[2])
                );
            }
        }
    }

    // -------------------------------------------------
    // REDUCER: performs the actual inner join
    // -------------------------------------------------

    public static class JoinReducer
            extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            List<String> rowsA = new ArrayList<>();
            List<String> rowsB = new ArrayList<>();

            for (Text value : values) {
                String[] parts = value.toString().split("\t", 3);
                if (parts.length < 3) continue;

                if ("A".equals(parts[0])) {
                    rowsA.add(parts[1] + "," + parts[2]);
                } else if ("B".equals(parts[0])) {
                    rowsB.add(parts[1] + "," + parts[2]);
                }
            }

            if (rowsA.isEmpty() || rowsB.isEmpty()) return;

            String composite = key.toString();
            int separator = composite.lastIndexOf('#');
            String joinKey = separator >= 0
                    ? composite.substring(0, separator) : composite;

            for (String a : rowsA) {
                for (String b : rowsB) {
                    context.write(new Text(joinKey),
                            new Text(a + " | " + b));
                }
            }
        }
    }

    // -------------------------------------------------
    // RANGE PARTITIONER
    // Generated keys: K00000, K00001, ...
    // -------------------------------------------------

    public static class RangePartitioner
            extends Partitioner<Text, Text>
            implements Configurable {

        private Configuration conf;

        @Override
        public void setConf(Configuration conf) {
            this.conf = conf;
        }

        @Override
        public Configuration getConf() {
            return conf;
        }

        @Override
        public int getPartition(Text key, Text value, int reducers) {
            if (reducers <= 1) return 0;

            String raw = key.toString();
            int separator = raw.lastIndexOf('#');
            String joinKey = separator >= 0
                    ? raw.substring(0, separator) : raw;

            try {
                String numericPart = joinKey.startsWith("K")
                        ? joinKey.substring(1)
                        : joinKey;

                int number = Integer.parseInt(numericPart);
                int maxKeys = conf.getInt("bd13.range.max.keys", 1000);

                return Math.min(
                    reducers - 1,
                    (int) (((long) number * reducers) / maxKeys)
                );
            } catch (Exception e) {
                return Math.floorMod(joinKey.hashCode(), reducers);
            }
        }
    }

    // -------------------------------------------------
    // JOB DRIVER
    // -------------------------------------------------

    public static void main(String[] args) throws Exception {

        Configuration conf = new Configuration();

        String[] remaining = new GenericOptionsParser(conf, args)
                .getRemainingArgs();

        if (remaining.length < 4) {
            System.err.println(
                "Usage: SkewJoin <strategy> <inputA> <inputB> <output> " +
                "[reducers] [heavyKeys] [saltBuckets]"
            );
            System.exit(2);
        }

        String strategy = remaining[0].toUpperCase(Locale.ROOT);
        String inputA = remaining[1];
        String inputB = remaining[2];
        String output = remaining[3];

        int reducers = remaining.length > 4
                ? Integer.parseInt(remaining[4]) : 4;

        String heavy = remaining.length > 5 ? remaining[5] : "";
        int salts = remaining.length > 6
                ? Integer.parseInt(remaining[6]) : 8;

        int rangeMaxKeys = remaining.length > 7
                ? Integer.parseInt(remaining[7]) : 1000;

        conf.setInt("bd13.range.max.keys", rangeMaxKeys);
        conf.set("bd13.strategy", strategy);
        conf.set("bd13.heavy.keys", heavy);
        conf.setInt("bd13.salt.buckets", salts);

        Job job = Job.getInstance(conf, "BD13-" + strategy + "-Join");
        job.setJarByClass(SkewJoin.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileOutputFormat.setOutputPath(job, new Path(output));

        if ("BROADCAST".equals(strategy)) {

            job.setMapperClass(BroadcastMapper.class);
            job.setNumReduceTasks(0);

            job.addCacheFile(
                new URI(inputB + "#table_B.csv")
            );

            FileInputFormat.addInputPath(job, new Path(inputA));

        } else if ("SALTING".equals(strategy)
                || "HYBRID".equals(strategy)
                || "RANGE".equals(strategy)) {

            job.setReducerClass(JoinReducer.class);
            job.setNumReduceTasks(reducers);

            if ("RANGE".equals(strategy)) {
                job.setPartitionerClass(RangePartitioner.class);
            } else {
                job.setPartitionerClass(HashPartitioner.class);
            }

            MultipleInputs.addInputPath(
                job, new Path(inputA),
                TextInputFormat.class, AMapper.class
            );

            MultipleInputs.addInputPath(
                job, new Path(inputB),
                TextInputFormat.class, BMapper.class
            );

        } else {
            throw new IllegalArgumentException(
                "Unknown strategy: " + strategy
            );
        }

        long start = System.currentTimeMillis();
        boolean success = job.waitForCompletion(true);
        long elapsed = System.currentTimeMillis() - start;

        System.out.println("Strategy: " + strategy);
        System.out.println("Execution time (ms): " + elapsed);
        System.out.println("Job success: " + success);

        System.exit(success ? 0 : 1);
    }
}
