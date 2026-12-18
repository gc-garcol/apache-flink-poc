package com.example.flink.wordcount;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;

import java.util.Locale;

/** Tách một dòng text thành các cặp (word, 1). Chữ thường, bỏ ký tự không phải chữ/số. */
public class Tokenizer implements FlatMapFunction<String, Tuple2<String, Long>> {

    @Override
    public void flatMap(String line, Collector<Tuple2<String, Long>> out) {
        if (line == null) {
            return;
        }
        for (String token : line.toLowerCase(Locale.ROOT).split("[^\\p{L}\\p{N}]+")) {
            if (!token.isEmpty()) {
                out.collect(Tuple2.of(token, 1L));
            }
        }
    }
}
