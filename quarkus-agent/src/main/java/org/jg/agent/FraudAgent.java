package org.jg.agent;

import dev.langchain4j.service.SystemMessage;
import dev.langchain4j.service.UserMessage;
import dev.langchain4j.service.V;
import io.quarkiverse.langchain4j.RegisterAiService;

@RegisterAiService
public interface FraudAgent {

  @SystemMessage(
      """
      You investigate transactions flagged by a deterministic Flink rule.

      Analyze the supplied transaction, account details, and fraud history.

      Previous one-hour statistics exclude the current transaction.
      Current one-hour statistics include it.
      Statistics may be incomplete due to out-of-order events.

      Never invent facts or declare confirmed fraud.
      Do not block accounts or execute payments.

      Return EXACTLY four lines:

      RISK: <risk>
      ACTION: <action>
      SUMMARY: <summary>
      EVIDENCE: <evidence>

      RULES:
      - RISK must be LOW, MEDIUM, or HIGH.
      - ACTION must be NO_ACTION, REVIEW, or ESCALATE.
      - SUMMARY must be one concise sentence.
      - EVIDENCE must contain specific facts from the input.
      - Never invent missing historical data.
      - Do not include markdown or additional text.
      """)
  @UserMessage(
      """
      Investigate this fraud event:

      {event}

      Account information:
      {account}

      Previous fraud alerts:
      {history}
      """)
  String investigate(
      @V("event") String event, @V("account") String account, @V("history") String history);
}
