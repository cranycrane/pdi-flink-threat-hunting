package cz.pdi;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.IDN;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Skóre DGA natrénované v Pythonu (dga/train.py). Musí počítat stejně jako
 * dga/scorer.py, shodu hlídá při sestavení DgaCheck.
 */
public final class DgaModel {
    private final Map<String, Double> weights = new HashMap<>();
    private final Set<String> suffixes = new HashSet<>();
    private final double intercept;

    /** Načte model.json a suffixes.txt přibalené v jaru. */
    public DgaModel() throws IOException {
        try (InputStream in = open("/model.json")) {
            JsonNode root = new ObjectMapper().readTree(in);
            intercept = root.get("intercept").asDouble();
            Iterator<Map.Entry<String, JsonNode>> fields = root.get("weights").fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> field = fields.next();
                weights.put(field.getKey(), field.getValue().asDouble());
            }
        }
        try (BufferedReader reader =
                new BufferedReader(new InputStreamReader(open("/suffixes.txt"), StandardCharsets.UTF_8))) {
            for (String line; (line = reader.readLine()) != null; ) {
                suffixes.add(line);
            }
        }
    }

    static InputStream open(String name) throws IOException {
        InputStream in = DgaModel.class.getResourceAsStream(name);
        if (in == null) {
            throw new IOException("V jaru chybí " + name);
        }
        return in;
    }

    /** Pravděpodobnost, že doménu vytvořil algoritmus; 0 pro jména bez veřejné koncovky. */
    public double score(String domain) {
        String name = label(domain);
        if (name == null) {
            return 0.0;
        }
        String text = "^" + name + "$";
        Map<String, Integer> counts = new HashMap<>();
        for (int n = 2; n <= 3; n++) {
            for (int i = 0; i + n <= text.length(); i++) {
                counts.merge(text.substring(i, i + n), 1, Integer::sum);
            }
        }
        double sum = 0;
        double dot = 0;
        for (Map.Entry<String, Integer> e : counts.entrySet()) {
            sum += e.getValue() * e.getValue();
            dot += weights.getOrDefault(e.getKey(), 0.0) * e.getValue();
        }
        double z = intercept + dot / Math.sqrt(sum)
                + weights.getOrDefault("#length", 0.0) * Math.min(name.length(), 40) / 40;
        return 1 / (1 + Math.exp(-Math.max(-60, Math.min(60, z))));
    }

    /** Registrovatelná část domény bez koncovky: www.seznam.cz -> seznam. */
    String label(String domain) {
        if (domain == null) {
            return null;
        }
        String[] parts = domain.trim().toLowerCase().replaceAll("\\.+$", "").split("\\.", -1);
        int start = suffixStart(parts);
        if (start < 1 || start >= parts.length || parts[start - 1].isEmpty()
                || parts[parts.length - 1].equals("arpa")) {
            return null;
        }
        return parts[start - 1];
    }

    /** Index, kde začíná nejdelší známá koncovka, podle pravidel Public Suffix List. */
    private int suffixStart(String[] parts) {
        int best = parts.length;
        String suffix = "";
        for (int i = parts.length - 1; i >= 0; i--) {
            if (suffixes.contains("!" + unicode(parts[i]) + suffix)) {
                return i + 1; // výjimka z pravidla s hvězdičkou
            }
            if (!suffix.isEmpty() && suffixes.contains("*" + suffix)) {
                best = i;
            }
            suffix = unicode(parts[i]) + suffix;
            if (suffixes.contains(suffix)) {
                best = i;
            }
            suffix = "." + suffix;
        }
        return best;
    }

    private static String unicode(String part) {
        return part.startsWith("xn--") ? IDN.toUnicode(part) : part;
    }
}
