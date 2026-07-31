package com.lindorm.bench.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@ConfigurationProperties(prefix = "benchmark")
public class BenchmarkProperties {

    private InfluxProps influx = new InfluxProps();
    private LindormProps lindorm = new LindormProps();
    private DefaultProps defaults = new DefaultProps();

    public InfluxProps getInflux() { return influx; }
    public void setInflux(InfluxProps influx) { this.influx = influx; }

    public LindormProps getLindorm() { return lindorm; }
    public void setLindorm(LindormProps lindorm) { this.lindorm = lindorm; }

    public DefaultProps getDefaults() { return defaults; }
    public void setDefaults(DefaultProps defaults) { this.defaults = defaults; }

    public static class InfluxProps {
        private String url;
        private String authUser = "";
        private String authPass = "";
        private String table = "device_msg_88_2";

        public String getUrl() { return url; }
        public void setUrl(String url) { this.url = url; }

        public String getAuthUser() { return authUser; }
        public void setAuthUser(String authUser) { this.authUser = authUser; }

        public String getAuthPass() { return authPass; }
        public void setAuthPass(String authPass) { this.authPass = authPass; }

        public String getTable() { return table; }
        public void setTable(String table) { this.table = table; }
    }

    public static class LindormProps {
        private String url;
        private String authUser = "root";
        private String authPass = "";
        private int concurrency = 32;
        private int maxFieldsPerQuery = 8;

        public String getUrl() { return url; }
        public void setUrl(String url) { this.url = url; }

        public String getAuthUser() { return authUser; }
        public void setAuthUser(String authUser) { this.authUser = authUser; }

        public String getAuthPass() { return authPass; }
        public void setAuthPass(String authPass) { this.authPass = authPass; }

        public int getConcurrency() { return concurrency; }
        public void setConcurrency(int concurrency) { this.concurrency = concurrency; }

        public int getMaxFieldsPerQuery() { return maxFieldsPerQuery; }
        public void setMaxFieldsPerQuery(int maxFieldsPerQuery) { this.maxFieldsPerQuery = maxFieldsPerQuery; }
    }

    public static class DefaultProps {
        private String deviceId = "24988";
        private List<Integer> fieldCounts = List.of(50, 100, 200, 300, 500);
        private int rounds = 5;
        private String isoStart;
        private String isoEnd;

        public String getDeviceId() { return deviceId; }
        public void setDeviceId(String deviceId) { this.deviceId = deviceId; }

        public List<Integer> getFieldCounts() { return fieldCounts; }
        public void setFieldCounts(List<Integer> fieldCounts) { this.fieldCounts = fieldCounts; }

        public int getRounds() { return rounds; }
        public void setRounds(int rounds) { this.rounds = rounds; }

        public String getIsoStart() { return isoStart; }
        public void setIsoStart(String isoStart) { this.isoStart = isoStart; }

        public String getIsoEnd() { return isoEnd; }
        public void setIsoEnd(String isoEnd) { this.isoEnd = isoEnd; }
    }
}
