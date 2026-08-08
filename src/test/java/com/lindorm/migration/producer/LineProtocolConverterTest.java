package com.lindorm.migration.producer;

import com.lindorm.migration.config.AppProperties;
import com.lindorm.migration.model.WriteBatch;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;

public class LineProtocolConverterTest {

    @Test
    public void testIntegerTypeFormatting() throws Exception {
        AppProperties props = new AppProperties();
        LineProtocolConverter converter = new LineProtocolConverter(props);

        String csvData = "name,id,time,fieldc101,fieldc102\n" +
                "device_info_2,DEV001,1700000000000,0.0,12.34\n";

        InputStream is = new ByteArrayInputStream(csvData.getBytes(StandardCharsets.UTF_8));
        Map<String, String> fieldTypes = new HashMap<>();
        fieldTypes.put("fieldc101", "integer");
        fieldTypes.put("fieldc102", "float");

        BlockingQueue<WriteBatch> queue = new ArrayBlockingQueue<>(10);
        List<CompletableFuture<Void>> futures = new ArrayList<>();

        long parsedRows = converter.convertAndEnqueue(is, 1L, fieldTypes, queue, futures);
        Assertions.assertEquals(1, parsedRows);

        WriteBatch batch = queue.poll();
        Assertions.assertNotNull(batch);

        String resultLp = new String(batch.getData(), StandardCharsets.UTF_8).trim();
        // fieldc101 should be formatted as 0i instead of 0.0 (which caused Lindorm LONG vs DOUBLE type conflict)
        Assertions.assertTrue(resultLp.contains("fieldc101=0i"), "Expected integer format with 'i' suffix, got: " + resultLp);
        Assertions.assertTrue(resultLp.contains("fieldc102=12.34"), "Expected float format, got: " + resultLp);
    }

    @Test
    public void testMultiTagFormatting() throws Exception {
        AppProperties props = new AppProperties();
        LineProtocolConverter converter = new LineProtocolConverter(props);

        // CSV containing both 'code' and 'id' as tags, and 'val' as field
        String csvData = "name,code,id,time,val\n" +
                "device_msg_2_3,C101,DEV001,1700000000000,99.5\n";

        InputStream is = new ByteArrayInputStream(csvData.getBytes(StandardCharsets.UTF_8));
        Map<String, String> fieldTypes = new HashMap<>();
        fieldTypes.put("val", "float");

        BlockingQueue<WriteBatch> queue = new ArrayBlockingQueue<>(10);
        List<CompletableFuture<Void>> futures = new ArrayList<>();

        long parsedRows = converter.convertAndEnqueue(is, 1L, fieldTypes, queue, futures);
        Assertions.assertEquals(1, parsedRows);

        WriteBatch batch = queue.poll();
        Assertions.assertNotNull(batch);

        String resultLp = new String(batch.getData(), StandardCharsets.UTF_8).trim();
        // Check that 'code' and 'id' are in the tags section before the space, and not in fields section
        Assertions.assertTrue(resultLp.startsWith("device_msg_2_3,code=C101,id=DEV001 ") || resultLp.startsWith("device_msg_2_3,id=DEV001,code=C101 "), 
                "Expected tags section to include code and id, got: " + resultLp);
        Assertions.assertTrue(resultLp.contains(" val=99.5 1700000000000"), "Expected val to be in fields section, got: " + resultLp);
    }
}
