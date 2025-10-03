package com.rate.limiter.model;

import java.io.Serializable;
import java.util.Objects;

public class RuleKey implements Serializable {
    private final String clientId;
    private final String tenantId;

    public RuleKey(String clientId, String tenantId) {
        this.clientId = clientId;
        this.tenantId = tenantId;
    }

    public String getClientId() { return clientId; }
    public String getTenantId() { return tenantId; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof RuleKey)) return false;
        RuleKey ruleKey = (RuleKey) o;
        return Objects.equals(clientId, ruleKey.clientId) &&
               Objects.equals(tenantId, ruleKey.tenantId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(clientId, tenantId);
    }

    @Override
    public String toString() {
        return "RuleKey{" + "clientId='" + clientId + '\'' + ", tenantId='" + tenantId + '\'' + '}';
    }
}
