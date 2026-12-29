package cz.pdi;

import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;

/** Funkce dga_score(doména) pro Flink SQL. */
public class DgaScore extends ScalarFunction {
    private transient DgaModel model;

    @Override
    public void open(FunctionContext context) throws Exception {
        model = new DgaModel();
    }

    public double eval(String domain) {
        return model.score(domain);
    }
}
