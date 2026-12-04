
import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class DropMapper
        extends Mapper<LongWritable, Text, Text, IntWritable> {

    private final Text towerId = new Text();
    private static final IntWritable ONE = new IntWritable(1);

    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString();

        String[] fields = line.split(",", -1);

        // Skip header and invalid records
        if (fields.length != 7 || fields[0].equalsIgnoreCase("call_id")) {
            return;
        }

        String tower = fields[3].trim();
        String status = fields[6].trim();

        if (status.equalsIgnoreCase("DROPPED")) {
            towerId.set(tower);
            context.write(towerId, ONE);
        }
    }
}

