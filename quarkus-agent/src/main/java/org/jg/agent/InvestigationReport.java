package org.jg.agent;

public record InvestigationReport(
    long transactionId,
    long accountId,
    long investigatedAt,
    String riskLevel,
    String summary,
    String suspiciousPatterns,
    String recommendedAction,
    String evidence,
    String status) {}
