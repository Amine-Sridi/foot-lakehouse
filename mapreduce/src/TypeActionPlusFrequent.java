import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Programme 1 : quel est le type d'action le plus frequent ?
 * Equivalent TP1 : "determiner le moyen de paiement le plus utilise".
 *
 * Colonnes de actions.tsv :
 *   date \t heure \t id_match \t equipe \t type_action \t joueur \t minute
 */
public class TypeActionPlusFrequent {

    /** MAP : une ligne -> (type_action, 1). */
    public static class ExtraireType extends Mapper<Object, Text, Text, IntWritable> {
        private static final IntWritable UN = new IntWritable(1);
        private final Text type = new Text();

        @Override
        protected void map(Object cle, Text ligne, Context ctx) throws IOException, InterruptedException {
            String[] c = ligne.toString().split("\t");
            if (c.length != 7) {
                ctx.getCounter("Qualite", "lignes_rejetees").increment(1);
                return;
            }
            type.set(c[4]);
            ctx.write(type, UN);
        }
    }

    /** COMBINER : additionne localement, sur chaque mapper, pour reduire le trafic reseau. */
    public static class Additionner extends Reducer<Text, IntWritable, Text, IntWritable> {
        @Override
        protected void reduce(Text cle, Iterable<IntWritable> valeurs, Context ctx)
                throws IOException, InterruptedException {
            int somme = 0;
            for (IntWritable v : valeurs) somme += v.get();
            ctx.write(cle, new IntWritable(somme));
        }
    }

    /** REDUCE : additionne et retient le maximum, ecrit a la fin (cleanup). */
    public static class TrouverMaximum extends Reducer<Text, IntWritable, Text, IntWritable> {
        private String gagnant = "";
        private int maximum = -1;

        @Override
        protected void reduce(Text cle, Iterable<IntWritable> valeurs, Context ctx)
                throws IOException, InterruptedException {
            int somme = 0;
            for (IntWritable v : valeurs) somme += v.get();
            if (somme > maximum) {
                maximum = somme;
                gagnant = cle.toString();
            }
            ctx.write(cle, new IntWritable(somme));
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            ctx.write(new Text("*** MAXIMUM : " + gagnant), new IntWritable(maximum));
        }
    }

    public static void main(String[] args) throws Exception {
        Job job = Job.getInstance(new Configuration(), "Type d'action le plus frequent");
        job.setJarByClass(TypeActionPlusFrequent.class);
        job.setMapperClass(ExtraireType.class);
        job.setCombinerClass(Additionner.class);
        job.setReducerClass(TrouverMaximum.class);
        job.setNumReduceTasks(1);                 // un seul reducer : le maximum est global
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
