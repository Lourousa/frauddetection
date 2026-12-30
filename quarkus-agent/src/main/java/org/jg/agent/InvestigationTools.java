package org.jg.agent;

import dev.langchain4j.agent.tool.P;
import dev.langchain4j.agent.tool.Tool;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

@ApplicationScoped
public class InvestigationTools {
  private static final Logger LOG = Logger.getLogger(InvestigationTools.class);
  @Inject FlussData data;

  @Tool("Look up current account details by account ID in Apache Fluss")
  public String getAccount(
      @P(value = "Account ID from the fraud event", required = true) long accountId)
      throws Exception {
    LOG.infof("AI TOOL CALLED: getAccount(accountId=%d)", accountId);
    return data.account(accountId);
  }

  @Tool(
      "Retrieve up to 10 most recent previous fraud alerts for an account, excluding the current transaction")
  public java.util.List<FraudHistoryEntry> getFraudHistory(
      @P(value = "Account ID from the fraud event", required = true) long accountId,
      @P(value = "Transaction ID of the current fraud event", required = true)
          long currentTransactionId)
      throws Exception {
    LOG.infof(
        "AI TOOL CALLED: getFraudHistory(accountId=%d, excludeTransactionId=%d)",
        accountId, currentTransactionId);
    return data.fraudHistory(accountId, currentTransactionId);
  }
}
