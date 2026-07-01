package com.lab.a5;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class DroughtLevelReducer extends Reducer<Text, Text, Text, Text> {

    private Text outValue = new Text();

    private static class Record {
        String date;
        double precip;
        Record(String date, double precip) {
            this.date = date;
            this.precip = precip;
        }
    }

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        List<Record> records = new ArrayList<>(90);
        List<Double> precipList = new ArrayList<>(90);

        // 第一遍：收集所有记录（深拷贝）
        for (Text val : values) {
            String[] parts = val.toString().split("\t", -1);
            if (parts.length < 2) continue;
            String date = parts[0];
            double precip;
            try {
                precip = Double.parseDouble(parts[1]);
            } catch (NumberFormatException e) {
                continue;
            }
            records.add(new Record(date, precip));
            precipList.add(precip);
        }

        int n = precipList.size();
        if (n == 0) return;

        Collections.sort(precipList);

        double p10 = percentile(precipList, n, 0.10);
        double p20 = percentile(precipList, n, 0.20);
        double p30 = percentile(precipList, n, 0.30);
        double p40 = percentile(precipList, n, 0.40);

        for (Record r : records) {
            String level = classify(r.precip, p10, p20, p30, p40);
            outValue.set(r.date + "\t" + r.precip + "\t" + level);
            context.write(key, outValue);
        }
    }

    private double percentile(List<Double> sorted, int n, double k) {
        double pos = (n - 1) * k;
        int lower = (int) Math.floor(pos);
        int upper = (int) Math.ceil(pos);
        if (lower == upper) {
            return sorted.get(lower);
        }
        double frac = pos - lower;
        return sorted.get(lower) * (1 - frac) + sorted.get(upper) * frac;
    }

    private String classify(double precip, double p10, double p20, double p30, double p40) {
        if (precip <= p10) return "特旱";
        if (precip <= p20) return "重旱";
        if (precip <= p30) return "中旱";
        if (precip <= p40) return "轻旱";
        return "无旱";
    }
}