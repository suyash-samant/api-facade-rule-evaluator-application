package com.rate.limiter.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class AggregatedCountEvent implements Serializable {
    private  String clientId;
    private  String tenantId;
    //    private final String apiName;
    private  long count;

    public String getTs() {
        return ts;
    }

    public void setTs(String ts) {
        this.ts = ts;
    }

    private String ts;

    public AggregatedCountEvent() {
    }

    public AggregatedCountEvent(String clientId, String tenantId, long count) {
        this.clientId = clientId;
        this.tenantId = tenantId;
//        this.apiName = apiName;
        this.count = count;
    }

    public String getClientId() { return clientId; }
    public void setClientId(String clientId) { this.clientId = clientId; }

    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }

    public long getCount() { return count; }
    public void setCount(long count) { this.count = count; }

    @Override
    public String toString() {
        return "AggregatedCountEvent{" +
                "clientId='" + clientId + '\'' +
                ", tenantId='" + tenantId + '\'' +
                ", count=" + count +
                ", ts='" + ts + '\'' +
                '}';
    }
}
