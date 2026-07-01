package com.lab.a5;

import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class DroughtLevelMapper extends Mapper<LongWritable, Text, Text, Text> {

    private Text outKey = new Text();
    private Text outValue = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) return;

        // 逗号分隔（22列）
        String[] cols = line.split(",", -1);
        if (cols.length < 22) return;   // 确保列数足够

        String stationId = cols[0];      // 第1列：站点ID
        String date = cols[1];           // 第2列：日期
        String precipStr = cols[5];      // 第6列：降水量（索引5）

        try {
            double precip = Double.parseDouble(precipStr);
            outKey.set(stationId);
            outValue.set(date + "\t" + precip);
            context.write(outKey, outValue);
        } catch (NumberFormatException e) {
            // 忽略无效数值
        }
    }
}