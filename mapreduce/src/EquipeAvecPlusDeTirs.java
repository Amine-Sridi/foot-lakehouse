import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Programme 2 : quelle equipe a le plus tire au but ?
 * Equivalent TP1 : "determiner le magasin ayant realise le plus de ventes".
 * Le combiner et le reducer du programme 1 sont reutilises tels quels.
 */
public class EquipeAvecPlusDeTirs {

    /** MAP : ne garde que les tirs -> (equipe, 1). */
    public static class ExtraireTirs extends Mapper<Object, Text, Text, IntWritable> {
        private static final IntWritable UN = new IntWritable(1);
        private final Text equipe = new Text();

        @Override
        protected void map(Object cle, Text ligne, Context ctx) throws IOException, InterruptedException {
            String[] c = ligne.toString().split("\t");
            if (c.length == 7 && c[4].equals("Tir")) {
                equipe.set(c[3]);
                ctx.write(equipe, UN);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Job job = Job.getInstance(new Configuration(), "Equipe avec le plus de tirs");
        job.setJarByClass(EquipeAvecPlusDeTirs.class);
        job.setMapperClass(ExtraireTirs.class);
        job.setCombinerClass(TypeActionPlusFrequent.Additionner.class);
        job.setReducerClass(TypeActionPlusFrequent.TrouverMaximum.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
