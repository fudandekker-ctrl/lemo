package org.cspark.metadata;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.expressions.Expressions;
import java.util.Map;
// Test-only native publisher. No cspark protocol or production implementation.
public final class IcebergOracle {
    public static void main(String[] args) {
        HadoopTables tables = new HadoopTables(new Configuration());
        if (args[0].equals("create")) {
            tables.create(new Schema(Types.NestedField.required(1,"x",Types.LongType.get())),
                PartitionSpec.unpartitioned(),Map.of("format-version","2"),args[1]);
        } else {
            Table table=tables.load(args[1]);
            if (args[0].equals("evolve")) {
                table.updateSpec().addField(Expressions.bucket("x",32)).commit();
                table.updateSchema().addColumn("note",Types.StringType.get()).commit();
            } else if (!args[0].equals("verify")) throw new IllegalArgumentException("unknown operation");
            System.out.println("schema="+table.schema().columns().size()+" specs="+table.specs().size());
        }
    }
}
