package com.rate.limiter.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;

@JsonIgnoreProperties(ignoreUnknown = true)
public class ApiEvent {
    public String tenantId;
    public String clientId;
    public String apiName;
    public String api;
    public long ts;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static ApiEvent fromJson(String json) throws Exception {
        return MAPPER.readValue(json, ApiEvent.class);
    }
}
