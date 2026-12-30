package org.jg.agent;

import dev.langchain4j.service.SystemMessage;
import dev.langchain4j.service.UserMessage;
import dev.langchain4j.service.V;
import io.quarkiverse.langchain4j.RegisterAiService;
import io.quarkiverse.langchain4j.ToolBox;

@RegisterAiService
public interface FraudAgent {
  @SystemMessage(
      """
 You investigate transactions already flagged by a deterministic Flink rule.
 The supplied previous one-hour statistics exclude the current transaction; current statistics include it.
 These statistics reflect already processed events and may be incomplete if records arrived out of order.
 Before producing the final investigation report, you MUST:

1. Call the account lookup tool using the accountId from the fraud event.
2. Call the fraud history tool using the accountId and transactionId
   from the fraud event.
3. Consider the results of both tools together with the supplied
   one-hour transaction statistics.
4. Only then generate the final investigation report.

Do not generate the final report without first calling both tools.
If a tool returns no data, explicitly mention that information
is unavailable. Never invent missing account or fraud history data.
Do not block accounts or execute payments.

Return EXACTLY four lines using this format:

RISK: <risk>
ACTION: <action>
SUMMARY: <summary>
EVIDENCE: <evidence>

RULES:
- Replace <risk> with exactly one of: LOW, MEDIUM, HIGH.
- Replace <action> with exactly one of: NO_ACTION, REVIEW, ESCALATE.
- SUMMARY must be one concise sentence.
- EVIDENCE must contain specific numeric facts from the input.
- Never copy the angle-bracket placeholders.
- Never list multiple options.
- Never use pipe characters.
- Never invent transaction history or statistics.
- If historical data is missing, explicitly say so.
- Do not include markdown, JSON, or additional text.

VALID EXAMPLE:

RISK: MEDIUM
ACTION: REVIEW
SUMMARY: Transaction amount is unusually high compared with recent activity.
EVIDENCE: Amount 1500.00 exceeds historical average 664.43 and maximum 1049.45.

INVALID EXAMPLE:

RISK: LOW|MEDIUM|HIGH
ACTION: NO_ACTION|REVIEW|ESCALATE

 """)
  @ToolBox(InvestigationTools.class)
  @UserMessage("Investigate this Flink fraud event: {event}")
  String investigate(@V("event") String event);
}
