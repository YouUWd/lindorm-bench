package com.lindorm.bench.model;

import com.lindorm.bench.config.BenchmarkProperties;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

@Component
public class DeviceRegistry {
    private List<DeviceType> allTypes;
    private List<DeviceInstance> localDevices;
    private List<DeviceInstance> allDevices;

    public void initialize(BenchmarkProperties props) {
        allTypes = new ArrayList<>();
        allDevices = new ArrayList<>();
        
        if (props.getAutoGenerate() != null && props.getAutoGenerate().isEnabled()) {
            generateTypesAndDevices(props.getAutoGenerate());
        } else if (props.getDeviceTypes() != null && !props.getDeviceTypes().isEmpty()) {
            loadFromConfig(props.getDeviceTypes());
        } else {
            throw new IllegalArgumentException("Must provide either auto-generate or device-types configuration");
        }

        localDevices = shardDevices(allDevices, props.getShard());
    }

    private void generateTypesAndDevices(BenchmarkProperties.AutoGenerateConfig config) {
        int totalDevices = config.getTotalDeviceCount();
        int typeCount = config.getTypeCount();
        int minFields = config.getFieldCountMin();
        int maxFields = config.getFieldCountMax();

        int devicesPerType = totalDevices / typeCount;
        int remainder = totalDevices % typeCount;

        for (int i = 1; i <= typeCount; i++) {
            String typeId = "type_" + i;
            int fieldCount = minFields + (minFields == maxFields ? 0 : ThreadLocalRandom.current().nextInt(maxFields - minFields + 1));
            DeviceType type = new DeviceType(typeId, fieldCount);
            allTypes.add(type);

            int countForThisType = devicesPerType + (i <= remainder ? 1 : 0);
            for (int j = 1; j <= countForThisType; j++) {
                String deviceId = typeId + "_dev_" + j;
                String region = "cn-hangzhou"; 
                allDevices.add(new DeviceInstance(deviceId, type, region));
            }
        }
    }

    private void loadFromConfig(List<BenchmarkProperties.DeviceTypeConfig> configs) {
        for (BenchmarkProperties.DeviceTypeConfig config : configs) {
            DeviceType type = new DeviceType(config.getTypeId(), config.getFieldCount());
            allTypes.add(type);
            
            for (int i = 1; i <= config.getDeviceCount(); i++) {
                String deviceId = config.getTypeId() + "_dev_" + i;
                String region = "cn-hangzhou";
                allDevices.add(new DeviceInstance(deviceId, type, region));
            }
        }
    }

    private List<DeviceInstance> shardDevices(List<DeviceInstance> devices, BenchmarkProperties.ShardConfig shard) {
        if (shard == null || shard.getTotalNodes() <= 1) {
            return new ArrayList<>(devices);
        }

        List<DeviceInstance> local = new ArrayList<>();
        int nodeId = shard.getNodeId();
        int totalNodes = shard.getTotalNodes();

        for (int i = 0; i < devices.size(); i++) {
            if (i % totalNodes == nodeId) {
                local.add(devices.get(i));
            }
        }
        return local;
    }

    public List<DeviceType> getAllTypes() {
        return allTypes;
    }

    public List<DeviceInstance> getLocalDevices() {
        return localDevices;
    }
}
