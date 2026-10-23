package org.cspark.hudi;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/** Independent native Spark/Hudi interoperability oracle; test-only. */
public final class Oracle {
    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder().master("local[1]").appName("cspark-hudi-oracle")
            .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
            .config("spark.sql.shuffle.partitions", "1").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        try {
            if (args[0].equals("archive")) {
                org.apache.hudi.common.table.HoodieTableMetaClient meta = org.apache.hudi.common.table.HoodieTableMetaClient.builder()
                    .setConf(new org.apache.hudi.storage.hadoop.HadoopStorageConfiguration(spark.sparkContext().hadoopConfiguration())).setBasePath(args[1]).build();
                java.util.Properties properties = new java.util.Properties();
                properties.setProperty("hoodie.keep.min.commits", "2"); properties.setProperty("hoodie.keep.max.commits", "3");
                properties.setProperty("hoodie.cleaner.commits.retained", "1"); properties.setProperty("hoodie.metadata.enable", "false");
                org.apache.hudi.config.HoodieWriteConfig config = org.apache.hudi.config.HoodieWriteConfig.newBuilder()
                    .withPath(args[1]).forTable(meta.getTableConfig().getTableName())
                    .withSchema(new org.apache.hudi.common.table.TableSchemaResolver(meta).getTableAvroSchema(false).toString())
                    .withProps(properties).build();
                try (org.apache.hudi.client.SparkRDDWriteClient client = new org.apache.hudi.client.SparkRDDWriteClient(
                    new org.apache.hudi.client.common.HoodieSparkEngineContext(org.apache.spark.api.java.JavaSparkContext.fromSparkContext(spark.sparkContext())), config)) {
                    client.archive();
                }
            } else if (args[0].equals("read")) {
                org.apache.spark.sql.DataFrameReader reader = spark.read().format("hudi");
                if (args.length == 4) reader = reader.option("as.of.instant", args[3]);
                Dataset<Row> data = reader.load(args[1]);
                for (String name : data.columns()) if (name.startsWith("_hoodie_")) data = data.drop(name);
                data.coalesce(1).write().parquet(args[2]);
            } else if (args[0].equals("write") || args[0].equals("upsert")) {
                spark.read().parquet(args[2]).write().format("hudi")
                    .option("hoodie.table.name", java.nio.file.Path.of(args[1]).getFileName().toString())
                    .option("hoodie.datasource.write.recordkey.field", args[3])
                    .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.NonpartitionedKeyGenerator")
                    .option("hoodie.datasource.write.partitionpath.field", "")
                    .option("hoodie.datasource.write.operation", args[0].equals("upsert") ? "upsert" : "bulk_insert")
                    .option("hoodie.datasource.write.precombine.field", args[3])
                    .option("hoodie.metadata.enable", "false").option("hoodie.clean.automatic", "false")
                    .option("hoodie.archive.automatic", "false").option("hoodie.compact.inline", "false")
                    .option("hoodie.insert.shuffle.parallelism", "1").option("hoodie.upsert.shuffle.parallelism", "1")
                    .mode("append").save(args[1]);
            } else throw new IllegalArgumentException("unknown oracle operation");
        } catch (Exception error) { throw new RuntimeException(error); }
        finally { spark.stop(); }
    }
}
