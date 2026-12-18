package com.example.flink.wordcount;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class TokenizerTest {

    private final Tokenizer tokenizer = new Tokenizer();

    private List<Tuple2<String, Long>> tokenize(String line) {
        List<Tuple2<String, Long>> out = new ArrayList<>();
        tokenizer.flatMap(line, new ListCollector<>(out));
        return out;
    }

    @Test
    void splitsLowercasesAndStripsPunctuation() {
        assertThat(tokenize("Hello, Flink! hello"))
                .containsExactly(Tuple2.of("hello", 1L), Tuple2.of("flink", 1L), Tuple2.of("hello", 1L));
    }

    @Test
    void keepsUnicodeLetters() {
        assertThat(tokenize("Xin chào Việt Nam"))
                .extracting(t -> t.f0)
                .containsExactly("xin", "chào", "việt", "nam");
    }

    @Test
    void ignoresBlankAndNull() {
        assertThat(tokenize("   ...  ")).isEmpty();
        assertThat(tokenize(null)).isEmpty();
    }
}
