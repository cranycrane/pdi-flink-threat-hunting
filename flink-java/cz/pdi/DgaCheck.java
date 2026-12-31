package cz.pdi;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

/** Compares the scores with the values from Python (dga/examples.csv). The build fails on a difference. */
public final class DgaCheck {
    public static void main(String[] args) throws Exception {
        DgaModel model = new DgaModel();
        int count = 0;
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(DgaModel.open("/examples.csv"), StandardCharsets.UTF_8))) {
            for (String line; (line = reader.readLine()) != null; count++) {
                String[] cells = line.split("\t");
                double actual = model.score(cells[0]);
                if (Math.abs(actual - Double.parseDouble(cells[1])) > 1e-9) {
                    throw new IllegalStateException(
                            cells[0] + ": Java " + actual + ", Python " + cells[1]);
                }
            }
        }
        if (count == 0) {
            throw new IllegalStateException("examples.csv je prázdný");
        }
        System.out.println("Skóre DGA se shoduje s Pythonem na " + count + " doménách");
    }
}
