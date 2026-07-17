package com.lindorm.bench.parser;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

import com.fasterxml.jackson.core.json.JsonReadFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.lindorm.bench.service.RoutingRuleService;
import com.lindorm.bench.service.SalvageRuleService;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Component
public class MqttLogParser {

    private static final Logger log = LoggerFactory.getLogger(MqttLogParser.class);
    private static final TypeReference<Map<String, Object>> MAP_TYPE_REF = new TypeReference<>() {};
    private static final Pattern DEVICE_ID_PATTERN = Pattern.compile("\"?id\"?\\s*:\\s*\"?([^\",\\}]+)\"?");
    private static final Pattern UNQUOTED_VALUE_PATTERN = Pattern.compile("(?<=:)\\s*([^\"'\\s,\\{\\}\\[\\]\\+]+)(?=\\s*[,\\}])");
    private static final Pattern VALID_NUMBER_PATTERN = Pattern.compile("^-?\\d+(\\.\\d+)?$");

    private final ObjectMapper objectMapper = JsonMapper.builder()
            .enable(JsonReadFeature.ALLOW_UNQUOTED_FIELD_NAMES)
            .enable(JsonReadFeature.ALLOW_SINGLE_QUOTES)
            .enable(JsonReadFeature.ALLOW_LEADING_ZEROS_FOR_NUMBERS)
            .build();
            
    private final RoutingRuleService routingRuleService;
    private final SalvageRuleService salvageRuleService;

    public MqttLogParser(RoutingRuleService routingRuleService, SalvageRuleService salvageRuleService) {
        this.routingRuleService = routingRuleService;
        this.salvageRuleService = salvageRuleService;
    }

    public ParsedPayload parse(String jsonPayload) {
        Map<String, Object> root;
        try {
            // 默认情况：绝大多数是正常 JSON，直接解析
            root = objectMapper.readValue(jsonPayload, MAP_TYPE_REF);
        } catch (Exception e) {
            // 解析失败：进入第一层漏斗，尝试使用动态规则库进行抢救
            String salvagedPayload = salvageRuleService.applyRules(jsonPayload);
            
            // 尝试通用型抢救：把所有无法解析为数字的未加引号的值，全部自动视为字符串包裹引号
            salvagedPayload = autoQuoteNonNumericValues(salvagedPayload);
            
            // 如果内容发生了改变，说明抢救规则命中并执行了替换
            if (!salvagedPayload.equals(jsonPayload)) {
                try {
                    // 再次尝试解析抢救后的 JSON
                    root = objectMapper.readValue(salvagedPayload, MAP_TYPE_REF);
                    // 抢救成功，更新 jsonPayload
                    jsonPayload = salvagedPayload; 
                } catch (Exception fallbackErr) {
                    // 抢救后依然解析失败，死信兜底
                    return handleDeadLetter(jsonPayload, fallbackErr);
                }
            } else {
                // 抢救规则未命中，无能为力，死信兜底
                return handleDeadLetter(jsonPayload, e);
            }
        }
        
        Object idObj = root.get("id");
        if (idObj == null) {
            return null;
        }
        String deviceId = idObj.toString();
        
        Number rt = (Number) root.get("rt");
        long timestamp = rt != null ? rt.longValue() : System.currentTimeMillis();

        Map<String, Object> metrics = new HashMap<>();
        Map<String, Object> states = new HashMap<>();
        
        for (Map.Entry<String, Object> entry : root.entrySet()) {
            String key = entry.getKey();
            // Skip system fields
            if ("id".equals(key) || "rt".equals(key)) {
                continue;
            }
            
            Object value = entry.getValue();
            String forcedDest = routingRuleService.getTargetDestination(key);
            
            if ("MYSQL_STATE".equals(forcedDest)) {
                states.put(key, value != null ? value.toString() : null);
            } else if ("TSDB_METRIC".equals(forcedDest) && value instanceof Number n) {
                metrics.put(key, n);
            } else {
                // Default fallback logic
                switch (value) {
                    case Number n -> metrics.put(key, n);
                    case String s -> states.put(key, s);
                    case Boolean b -> states.put(key, b);
                    case null -> {} // Skip nulls
                    default -> states.put(key, value.toString()); // Complex objects stringified
                }
            }
        }
        
        return new ParsedPayload(deviceId, timestamp, metrics, states);
    }
    
    private ParsedPayload handleDeadLetter(String jsonPayload, Exception e) {
        // Dead letter payload: Do not discard! Extract id and store the raw payload into MySQL state log.
        try {
            Matcher m = DEVICE_ID_PATTERN.matcher(jsonPayload);
            String deviceId = m.find() ? m.group(1) : "UNKNOWN";
            
            Map<String, Object> states = new HashMap<>();
            states.put("_raw_malformed_payload", jsonPayload);
            states.put("_parse_error", e.getMessage());
            
            // Return parsed payload with empty metrics, but populated states for MySQL Dead Letter
            return new ParsedPayload(deviceId, System.currentTimeMillis(), new HashMap<>(), states);
        } catch (Exception fallbackErr) {
            log.error("Critically failed to process dead letter payload: {}", jsonPayload, fallbackErr);
            return null;
        }
    }

    private String autoQuoteNonNumericValues(String json) {
        try {
            Matcher matcher = UNQUOTED_VALUE_PATTERN.matcher(json);
            StringBuilder sb = new StringBuilder();
            while (matcher.find()) {
                String val = matcher.group(1);
                // 如果既不是合法的数字，也不是布尔值/null，则将其视为字符串，用双引号包裹
                if (!VALID_NUMBER_PATTERN.matcher(val).matches()
                        && !val.equalsIgnoreCase("true")
                        && !val.equalsIgnoreCase("false")
                        && !val.equalsIgnoreCase("null")) {
                    matcher.appendReplacement(sb, Matcher.quoteReplacement("\"" + val + "\""));
                } else {
                    matcher.appendReplacement(sb, Matcher.quoteReplacement(val));
                }
            }
            matcher.appendTail(sb);
            return sb.toString();
        } catch (Exception e) {
            log.error("Failed to auto-quote non-numeric values", e);
            return json;
        }
    }
}
