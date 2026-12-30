package org.jg.agent;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.control.ActivateRequestContext;
import jakarta.inject.Inject;
import java.time.Instant;
import java.util.List;
import java.util.regex.*;
import org.jboss.logging.Logger;

@ApplicationScoped
public class InvestigationService {
  private static final Logger LOG = Logger.getLogger(InvestigationService.class);

  @Inject FraudAgent agent;
  @Inject FlussData flussData;
  @Inject InvestigationRepository repository;

  @ActivateRequestContext
  public InvestigationReport investigate(FraudEvent event) throws Exception {
    if (event == null
        || event.transactionId() <= 0
        || event.accountId() <= 0
        || event.amount() == null
        || event.createdAt() <= 0) throw new IllegalArgumentException("Incomplete fraud event");
    String account = flussData.account(event.accountId());

    List<FraudHistoryEntry> history =
        flussData.fraudHistory(event.accountId(), event.transactionId());

    LOG.infof(
        "Investigation evidence retrieved for accountId=%d, transactionId=%d, historyCount=%d",
        event.accountId(), event.transactionId(), history.size());

    String response = agent.investigate(event.toString(), account, history.toString());

    LOG.infof("AI response length: %d", response == null ? -1 : response.length());

    LOG.infof("AI response: %s", response);
    String risk = field(response, "RISK");
    String action = field(response, "ACTION");
    String summary = field(response, "SUMMARY");
    String evidence = field(response, "EVIDENCE");
    if (!risk.matches("LOW|MEDIUM|HIGH")
        || !action.matches("NO_ACTION|REVIEW|ESCALATE")
        || summary.isBlank()
        || evidence.isBlank())
      throw new IllegalStateException(
          "Invalid AI investigation output; not checkpointing the event");
    InvestigationReport report =
        new InvestigationReport(
            event.transactionId(),
            event.accountId(),
            Instant.now().toEpochMilli(),
            risk,
            summary,
            "[]",
            action,
            evidence,
            "COMPLETED");
    repository.save(report);
    return report;
  }

  private static String field(String text, String label) {
    if (text == null) return "";
    Matcher matcher = Pattern.compile("(?m)^" + label + ":\\s*(.+)$").matcher(text);
    return matcher.find() ? matcher.group(1).trim() : "";
  }
}
