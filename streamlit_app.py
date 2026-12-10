"""ResolveIQ — standalone Streamlit demo.

Self-contained: no Docker, Postgres, or Redis required.
Pre-loaded with 50 synthetic support requests and saved analysis results.
Set GROQ_API_KEY in Streamlit secrets or the environment for live analysis.
An explicit live submission sends the request subject and body to Groq.
The connected local-development stack uses PostgreSQL, Redis, and FastAPI.
"""

import os
import time
from collections import Counter
from typing import Literal

from dotenv import load_dotenv
import pandas as pd
import streamlit as st
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_groq import ChatGroq
from pydantic import BaseModel, Field

from ui_branding import APP_NAME, APP_DESCRIPTION, render_sidebar_branding

# Must run before st.secrets is accessed so local .env is visible to get_api_key().
load_dotenv()


# ── Schema ───────────────────────────────────────────────────────────────────
# Mirrors dtos/llm.py — inlined here so this file has zero imports from the
# project's db/repositories/services layers (which require Postgres + Redis).

class TriageOutput(BaseModel):
    priority: Literal["low", "medium", "high", "critical"] = Field(
        ...,
        description=(
            "How urgent is this ticket? "
            "critical = production outage, security incident, or churn threat. "
            "high = blocked workflow, time-sensitive. "
            "medium = non-urgent issue. "
            "low = general question or feature request."
        ),
    )
    category: Literal["billing", "technical", "feature_request", "complaint", "general"] = Field(
        ...,
        description=(
            "billing = payments/invoices. technical = errors/bugs/API failures. "
            "feature_request = new functionality. complaint = frustration/churn risk. "
            "general = questions/onboarding."
        ),
    )
    sentiment: Literal["positive", "neutral", "negative", "angry"] = Field(
        ...,
        description=(
            "positive = grateful/excited. neutral = businesslike. "
            "negative = frustrated. angry = furious/threatening/escalating."
        ),
    )
    summary: str = Field(..., min_length=1, max_length=500)
    tags: list[str] = Field(..., description="2–5 kebab-case tags.")


# ── Demo data ─────────────────────────────────────────────────────────────────
# 50 synthetic support requests with saved analysis results.
# Even spread across priority, category, and sentiment.

DEMO_TICKETS: list[dict] = [
    {
        "id": "ticket_007",
        "subject": "SSO login failing for some users",
        "from_name": "Diego Romero",
        "from_email": "diego.romero@example.com",
        "body": (
            "Hello support,\n\nOur Okta SSO is working for most of the team but four users "
            "get a 'SAML response invalid' error on sign-in. Same Okta config, same group "
            "assignment. We tried removing and re-adding their accounts but the error persists.\n\n"
            "Could you check our SSO logs from your end? Domain: example.com"
        ),
        "priority": "critical",
        "category": "technical",
        "sentiment": "negative",
        "summary": "Four users receive 'SAML response invalid' during Okta SSO despite valid config and repeated account re-addition.",
        "tags": ["sso-failure", "saml-error", "okta", "auth-blocked", "multi-user"],
    },
    {
        "id": "ticket_010",
        "subject": "Webhook integration returning errors",
        "from_name": "Li Na",
        "from_email": "li.na@example.com",
        "body": (
            "Hi,\n\nOur webhook endpoint started returning 500s on your side starting yesterday "
            "around 14:00 UTC. We haven't changed anything on our end. Could you check if there's "
            "a payload format change or rate limit we're hitting? Our retry count is up to ~200 "
            "failed deliveries.\n\nURL: https://example.com/demo/webhook"
        ),
        "priority": "critical",
        "category": "technical",
        "sentiment": "negative",
        "summary": "Webhook endpoint has been returning 500s since 14:00 UTC with ~200 failed deliveries and no changes on the customer's end.",
        "tags": ["webhook-failure", "500-error", "integration-down", "urgent"],
    },
    {
        "id": "ticket_001",
        "subject": "Unable to sign in after password reset",
        "from_name": "Aarav Mehta",
        "from_email": "aarav.mehta@example.com",
        "body": (
            "Hi team,\n\nI reset my password about 20 minutes ago using the email link, and now "
            "I can't get past the sign-in screen. It just says 'Invalid credentials' even though "
            "I've tried the new password three times. Cleared cache too. Could someone take a look?\n\n"
            "Thanks,\nAarav"
        ),
        "priority": "high",
        "category": "technical",
        "sentiment": "negative",
        "summary": "Customer cannot log in after a password reset; 'Invalid credentials' error persists after clearing cache.",
        "tags": ["login-issue", "password-reset", "auth-error"],
    },
    {
        "id": "ticket_002",
        "subject": "API requests timing out intermittently",
        "from_name": "Priya Nair",
        "from_email": "priya.nair@example.com",
        "body": (
            "Hello,\n\nWe're seeing intermittent 504 timeouts on our API calls — about 1 in every "
            "8 requests over the last two days. Endpoints affected are /v1/contacts and /v1/messages. "
            "Latency on the successful calls is also higher than usual (~3-4s vs the normal 600ms).\n\n"
            "Anything ongoing on your side? Happy to share request IDs if helpful."
        ),
        "priority": "high",
        "category": "technical",
        "sentiment": "neutral",
        "summary": "1-in-8 API requests return 504 with elevated latency on /v1/contacts and /v1/messages over the past two days.",
        "tags": ["api-timeout", "504-error", "performance", "latency"],
    },
    {
        "id": "ticket_009",
        "subject": "Refund request for duplicate charge",
        "from_name": "Jean Dupont",
        "from_email": "jean.dupont@example.com",
        "body": (
            "Hello,\n\nWe were charged twice on April 5th — once at 8:43 AM and again at 8:46 AM, "
            "both for $249. Looks like a payment retry got through. Could you refund the duplicate? "
            "I can send transaction IDs if needed.\n\nMerci."
        ),
        "priority": "high",
        "category": "billing",
        "sentiment": "neutral",
        "summary": "Customer was charged $249 twice within 3 minutes on April 5th due to a payment retry and is requesting a refund.",
        "tags": ["duplicate-charge", "refund-request", "payment-error"],
    },
    {
        "id": "ticket_033",
        "subject": "Refund status follow-up",
        "from_name": "Pierre Laurent",
        "from_email": "pierre.laurent@example.com",
        "body": (
            "Hi,\n\nFollowing up on a refund request I submitted 8 days ago (ticket #44218). "
            "I was told it'd take 5 business days but I haven't seen the credit on my card or "
            "any update from your team. Could you check the status?\n\nPierre"
        ),
        "priority": "high",
        "category": "billing",
        "sentiment": "negative",
        "summary": "Customer following up on an 8-day-old refund that was promised in 5 business days with no credit or update received.",
        "tags": ["refund-followup", "sla-breach", "billing-delay", "churn-risk"],
    },
    {
        "id": "ticket_003",
        "subject": "Question about latest invoice",
        "from_name": "Chen Wei",
        "from_email": "chen.wei@example.com",
        "body": (
            "Hi,\n\nGot the May invoice this morning and noticed it's higher than what I expected "
            "based on our plan. We're on the Pro tier ($79/mo) but the invoice came in at $112. "
            "Could you help me understand the breakdown? I don't see line items in the PDF.\n\nThanks."
        ),
        "priority": "medium",
        "category": "billing",
        "sentiment": "neutral",
        "summary": "Pro-tier customer received a $112 invoice instead of the expected $79 and needs a breakdown of additional charges.",
        "tags": ["billing-discrepancy", "invoice-question", "pro-plan"],
    },
    {
        "id": "ticket_005",
        "subject": "Dashboard widgets not loading",
        "from_name": "Kwame Mensah",
        "from_email": "kwame.mensah@example.com",
        "body": (
            "Hey,\n\nMost of my dashboard widgets are stuck on the loading spinner this morning. "
            "The Revenue and Active Users widgets work fine, but everything in the lower half of "
            "the page never finishes loading. Tried Chrome and Firefox, same behavior on both.\n\n"
            "Let me know what you need from me to debug."
        ),
        "priority": "medium",
        "category": "technical",
        "sentiment": "negative",
        "summary": "Multiple dashboard widgets are indefinitely loading in both Chrome and Firefox while two widgets work normally.",
        "tags": ["dashboard-issue", "loading-error", "widgets", "cross-browser"],
    },
    {
        "id": "ticket_016",
        "subject": "Suggestion for customizable table columns",
        "from_name": "Mei Zhang",
        "from_email": "mei.zhang@example.com",
        "body": (
            "Hi,\n\nA small ask — could the table view on the Customers page support hiding/showing "
            "columns? Right now I have to scroll horizontally for fields I don't care about, and the "
            "ones I do use most (LTV, segment, last_seen) are off-screen. Even just remembering my "
            "last selection would help.\n\nCheers."
        ),
        "priority": "low",
        "category": "feature_request",
        "sentiment": "positive",
        "summary": "Customer requests customizable column visibility on the Customers table to surface key fields and reduce scrolling.",
        "tags": ["feature-request", "table-columns", "ux-improvement"],
    },
    {
        "id": "ticket_004",
        "subject": "Need help inviting new users",
        "from_name": "Sofia Alvarez",
        "from_email": "sofia.alvarez@example.com",
        "body": (
            "Hello,\n\nI'm trying to add two new teammates to our workspace but I don't see the "
            "invite button on the Members page. Is this restricted by role? I'm currently a Member, "
            "not an Admin — does that block invites?\n\nJust want to confirm before I bother our admin.\n\nSofia"
        ),
        "priority": "low",
        "category": "general",
        "sentiment": "neutral",
        "summary": "Customer cannot locate the invite button on the Members page and suspects their Member role may restrict the action.",
        "tags": ["user-invite", "permissions", "workspace-setup"],
    },
    # ── Tickets 11-16 (from live triage session) ─────────────────────────────
    {
        "id": "ticket_041",
        "subject": "Charged twice this month — need immediate refund",
        "from_name": "Rachel Okonkwo",
        "from_email": "rachel.okonkwo@example.com",
        "body": (
            "Your system billed my card twice on the 1st and again on the 4th. That's $198 taken "
            "from my account without any explanation. I've emailed twice with no reply. If this "
            "isn't resolved today I'm filing a chargeback and cancelling my subscription immediately."
        ),
        "priority": "critical",
        "category": "billing",
        "sentiment": "angry",
        "summary": "Customer billed $198 twice in four days with no response from support; threatening chargeback and cancellation.",
        "tags": ["double-charge", "refund-urgent", "churn-risk", "chargeback-threat"],
    },
    {
        "id": "ticket_042",
        "subject": "API returning 500 errors on bulk import endpoint",
        "from_name": "Sven Lindqvist",
        "from_email": "sven.lindqvist@example.com",
        "body": (
            "Our nightly data sync job has been failing since Tuesday. The /api/v2/import/bulk "
            "endpoint returns a 500 with no body for payloads over 500 rows. Smaller batches work "
            "fine. This is blocking our reporting pipeline — please advise urgently."
        ),
        "priority": "high",
        "category": "technical",
        "sentiment": "negative",
        "summary": "Bulk import endpoint returns 500 for payloads over 500 rows, blocking the nightly reporting pipeline since Tuesday.",
        "tags": ["bulk-import", "500-error", "api-failure", "pipeline-blocked"],
    },
    {
        "id": "ticket_043",
        "subject": "Can you add CSV export for audit logs?",
        "from_name": "Tanya Mehrotra",
        "from_email": "tanya.mehrotra@example.com",
        "body": (
            "Hi team! Love the product. One thing that would really help our compliance team is a "
            "CSV export for the audit log section. Right now we have to copy-paste manually. Would "
            "this be something you could add? Happy to provide more detail if useful."
        ),
        "priority": "medium",
        "category": "feature_request",
        "sentiment": "positive",
        "summary": "Customer requests CSV export for audit logs to streamline compliance team workflows.",
        "tags": ["audit-log", "csv-export", "compliance", "feature-request"],
    },
    {
        "id": "ticket_044",
        "subject": "Question about user seat limits on the Pro plan",
        "from_name": "Marcus Webb",
        "from_email": "marcus.webb@example.com",
        "body": (
            "Hi, we're evaluating your Pro plan and wanted to confirm — does the 25-seat limit "
            "apply per workspace or per organisation? We have two separate workspaces under the "
            "same billing account. Thanks."
        ),
        "priority": "low",
        "category": "general",
        "sentiment": "neutral",
        "summary": "Pre-sales inquiry asking whether the Pro plan's 25-seat limit applies per workspace or per organisation.",
        "tags": ["seat-limits", "pro-plan", "pre-sales", "workspace"],
    },
    {
        "id": "ticket_045",
        "subject": "Onboarding was a disaster — seriously considering leaving",
        "from_name": "Priya Anand",
        "from_email": "priya.anand@example.com",
        "body": (
            "We signed up three weeks ago and the onboarding experience has been genuinely terrible. "
            "The docs contradict each other, the setup wizard broke halfway through, and support took "
            "4 days to respond. Our team has lost faith in the product. What are you going to do about this?"
        ),
        "priority": "high",
        "category": "complaint",
        "sentiment": "angry",
        "summary": "Customer reports broken setup wizard, contradictory docs, and 4-day support delays three weeks into onboarding.",
        "tags": ["onboarding-failure", "churn-risk", "slow-support", "docs-issue"],
    },
    {
        "id": "ticket_046",
        "subject": "Webhook not firing on ticket status change",
        "from_name": "James Oduya",
        "from_email": "james.oduya@example.com",
        "body": (
            "I've configured a webhook for the ticket.status_changed event but it doesn't seem to "
            "be firing. Checked our receiving endpoint logs — nothing is hitting it. The webhook "
            "shows as active in settings. Can you help me debug this?"
        ),
        "priority": "high",
        "category": "technical",
        "sentiment": "negative",
        "summary": "Configured webhook for ticket.status_changed event is not firing despite showing as active in settings.",
        "tags": ["webhook", "event-not-firing", "integration", "debug-needed"],
    },
    # ── Tickets 17-30 (balancing to ~30 total, even spread) ──────────────────
    {
        "id": "ticket_047",
        "subject": "Service outage not communicated — we lost a client",
        "from_name": "Amara Diallo",
        "from_email": "amara.diallo@example.com",
        "body": (
            "Your platform was down for over 90 minutes yesterday morning with zero communication "
            "on your status page or via email. One of our enterprise clients was watching a live "
            "demo at the time — we lost the deal. This is completely unacceptable. I need a call "
            "with your VP of Engineering today."
        ),
        "priority": "critical",
        "category": "complaint",
        "sentiment": "angry",
        "summary": "90-minute outage with no status page update caused a customer to lose an enterprise deal during a live demo.",
        "tags": ["outage", "no-communication", "enterprise-impact", "escalation", "churn-risk"],
    },
    {
        "id": "ticket_048",
        "subject": "Charged $249 after I cancelled — want this reversed now",
        "from_name": "Fatima Al-Hassan",
        "from_email": "fatima.alhassan@example.com",
        "body": (
            "I cancelled my subscription on the 28th of last month and received a cancellation "
            "confirmation email. You then charged my card $249 on the 1st anyway. I have the "
            "cancellation email as proof. Reverse this charge immediately or I'm disputing it "
            "with my bank."
        ),
        "priority": "critical",
        "category": "billing",
        "sentiment": "angry",
        "summary": "Customer was charged $249 after confirmed cancellation and is threatening a bank dispute.",
        "tags": ["post-cancellation-charge", "refund-urgent", "billing-error", "churn"],
    },
    {
        "id": "ticket_049",
        "subject": "Data gone after your migration — years of records missing",
        "from_name": "Tomás Herrera",
        "from_email": "tomas.herrera@example.com",
        "body": (
            "After the platform migration you ran last weekend, all our records from 2021–2022 "
            "are missing from the dashboard. The data is not in exports either. We have compliance "
            "obligations tied to these records. This is a critical data loss situation and I need "
            "an immediate response from your engineering team."
        ),
        "priority": "critical",
        "category": "technical",
        "sentiment": "angry",
        "summary": "Two years of customer records are missing post-migration with compliance implications; engineering escalation required.",
        "tags": ["data-loss", "migration-failure", "compliance-risk", "critical-escalation"],
    },
    {
        "id": "ticket_050",
        "subject": "Third time reporting the same bug — still not fixed",
        "from_name": "Olga Petrov",
        "from_email": "olga.petrov@example.com",
        "body": (
            "This is my third support ticket about the same export bug. Ticket #31199 was 'resolved' "
            "but the issue came back within a week. Ticket #33402 was marked resolved without anyone "
            "even contacting me. And now it's broken again. I'm seriously questioning whether this "
            "team actually fixes anything."
        ),
        "priority": "high",
        "category": "complaint",
        "sentiment": "angry",
        "summary": "Customer has filed three tickets for the same recurring export bug that keeps being closed without resolution.",
        "tags": ["repeat-issue", "export-bug", "unresolved", "churn-risk", "escalation"],
    },
    {
        "id": "ticket_051",
        "subject": "Would love rate-limit headers in API responses",
        "from_name": "Nikhil Sharma",
        "from_email": "nikhil.sharma@example.com",
        "body": (
            "Hey, quick feature suggestion — it'd be really helpful if the API returned standard "
            "rate-limit headers (X-RateLimit-Remaining, X-RateLimit-Reset). Right now we have to "
            "wait for a 429 to know we're close to the limit. Adding these would make it much "
            "easier to build adaptive clients. Thanks!"
        ),
        "priority": "medium",
        "category": "feature_request",
        "sentiment": "positive",
        "summary": "Developer requests standard X-RateLimit headers in API responses to enable proactive throttling on the client side.",
        "tags": ["api", "rate-limit-headers", "developer-experience", "feature-request"],
    },
    {
        "id": "ticket_052",
        "subject": "Switching to a competitor if this isn't resolved this week",
        "from_name": "Lucas Ferreira",
        "from_email": "lucas.ferreira@example.com",
        "body": (
            "We've been trying to get the Salesforce sync working for three weeks. Every time "
            "we think it's fixed, fields start desyncing again. I've spent more time debugging "
            "your integration than actually using the product. We're evaluating alternatives "
            "this week — what can you do for us?"
        ),
        "priority": "medium",
        "category": "complaint",
        "sentiment": "angry",
        "summary": "Three-week-old Salesforce sync issue keeps recurring; customer is actively evaluating competitors.",
        "tags": ["salesforce-sync", "integration-bug", "churn-risk", "competitor-mention"],
    },
    {
        "id": "ticket_053",
        "subject": "Any plans for a mobile app?",
        "from_name": "Aisling Murphy",
        "from_email": "aisling.murphy@example.com",
        "body": (
            "Hi there! I love using the platform on desktop but I'm often on the go and would "
            "really benefit from a mobile app — even a read-only version for dashboards would be "
            "great. Is this on the roadmap? I'd happily join a beta if there's one planned."
        ),
        "priority": "medium",
        "category": "feature_request",
        "sentiment": "positive",
        "summary": "Customer requests a mobile app or read-only mobile dashboard and volunteers for beta testing.",
        "tags": ["mobile-app", "roadmap", "beta-interest", "feature-request"],
    },
    {
        "id": "ticket_054",
        "subject": "How do I submit a GDPR data export request?",
        "from_name": "Elin Johansson",
        "from_email": "elin.johansson@example.com",
        "body": (
            "Hi, one of our end-users has submitted a GDPR data subject access request. Could "
            "you point me to the process for exporting all data associated with a specific user "
            "account? I couldn't find a self-serve option in the settings. Thanks."
        ),
        "priority": "medium",
        "category": "general",
        "sentiment": "neutral",
        "summary": "Customer needs guidance on processing a GDPR data subject access request and cannot find the self-serve export option.",
        "tags": ["gdpr", "data-export", "compliance", "user-data"],
    },
    {
        "id": "ticket_055",
        "subject": "Looking to downgrade — what do I lose on the Starter plan?",
        "from_name": "Derek Osei",
        "from_email": "derek.osei@example.com",
        "body": (
            "Hi, we're looking to reduce costs and thinking about moving from Pro to Starter. "
            "Could you confirm which features we'd lose? Mainly concerned about the API access "
            "and the custom reporting — are either of those available on Starter?\n\nThanks."
        ),
        "priority": "medium",
        "category": "billing",
        "sentiment": "neutral",
        "summary": "Customer considering downgrade from Pro to Starter and wants clarity on API access and custom reporting availability.",
        "tags": ["downgrade", "plan-comparison", "api-access", "billing"],
    },
    {
        "id": "ticket_056",
        "subject": "Support response times are unacceptably slow",
        "from_name": "Ingrid Bakke",
        "from_email": "ingrid.bakke@example.com",
        "body": (
            "We're on the Pro plan which advertises 24-hour support response. My last two tickets "
            "took 3 days and 5 days respectively to get a first reply. That's not what we're "
            "paying for. Please acknowledge this and tell me what you're doing to fix it."
        ),
        "priority": "medium",
        "category": "complaint",
        "sentiment": "negative",
        "summary": "Pro plan customer experiencing 3–5 day response times against an advertised 24-hour SLA.",
        "tags": ["sla-breach", "slow-support", "pro-plan", "response-time"],
    },
    {
        "id": "ticket_057",
        "subject": "Request: dark mode for the dashboard",
        "from_name": "Yuki Tanaka",
        "from_email": "yuki.tanaka@example.com",
        "body": (
            "Hi! Small quality-of-life request — would love a dark mode option for the dashboard. "
            "I work long hours and the bright white background is tough on the eyes by end of day. "
            "Lots of tools support it now and it would make a real difference for me. Thanks!"
        ),
        "priority": "low",
        "category": "feature_request",
        "sentiment": "positive",
        "summary": "Customer requests a dark mode option for the dashboard to reduce eye strain during long work sessions.",
        "tags": ["dark-mode", "ui-improvement", "feature-request", "accessibility"],
    },
    {
        "id": "ticket_058",
        "subject": "Just wanted to say — your support last week was excellent",
        "from_name": "Amelia Carter",
        "from_email": "amelia.carter@example.com",
        "body": (
            "Hi, I just wanted to send a quick note to say your support team was fantastic last "
            "week when I was having trouble with the integration setup. Arjun walked me through "
            "everything patiently and we got it working in under an hour. Please pass on my thanks!"
        ),
        "priority": "low",
        "category": "general",
        "sentiment": "positive",
        "summary": "Customer complimenting support agent Arjun for patient, effective help resolving an integration setup issue.",
        "tags": ["positive-feedback", "agent-shoutout", "integration-support"],
    },
    {
        "id": "ticket_059",
        "subject": "Navigation is confusing — can't find anything",
        "from_name": "Ravi Subramanian",
        "from_email": "ravi.subramanian@example.com",
        "body": (
            "I've been using the platform for a month now and I still can't find things without "
            "searching for them. The sidebar groupings don't match how I think about my workflows. "
            "Is there a way to customise the navigation, or is a redesign planned? It's slowing "
            "my team down."
        ),
        "priority": "low",
        "category": "general",
        "sentiment": "negative",
        "summary": "Customer finds sidebar navigation unintuitive after a month of use and asks about customisation or a planned redesign.",
        "tags": ["navigation", "ux-feedback", "sidebar", "discoverability"],
    },
    {
        "id": "ticket_060",
        "subject": "Zapier integration — is it on the roadmap?",
        "from_name": "Chloe Martin",
        "from_email": "chloe.martin@example.com",
        "body": (
            "Hi, do you have a Zapier integration or is one planned? We use Zapier to connect "
            "all our tools and it would save us a lot of manual work if we could trigger "
            "automations based on ticket events. Even a basic trigger/action set would be great."
        ),
        "priority": "low",
        "category": "feature_request",
        "sentiment": "neutral",
        "summary": "Customer asking whether a Zapier integration is available or planned to enable automation based on ticket events.",
        "tags": ["zapier", "integration", "automation", "roadmap", "feature-request"],
    },
    # ── Tickets 31-50 (+20, balanced to 50 total) ─────────────────────────────
    {
        "id": "ticket_061",
        "subject": "Account suspended despite payment going through",
        "from_name": "Kofi Asante",
        "from_email": "kofi.asante@example.com",
        "body": (
            "Our account was suspended this morning with a 'payment failed' banner, yet my bank "
            "confirms the charge of $349 cleared yesterday at 09:14. Our entire team is locked out "
            "and we have client deliverables due today. This needs to be fixed in the next hour or "
            "I am escalating to my legal team."
        ),
        "priority": "critical",
        "category": "billing",
        "sentiment": "angry",
        "summary": "Account suspended for non-payment despite confirmed bank charge of $349; full team locked out with client deliverables due.",
        "tags": ["account-suspended", "false-payment-failure", "urgent", "churn-risk"],
    },
    {
        "id": "ticket_062",
        "subject": "Connection pool exhausted — production site is down",
        "from_name": "Hana Kobayashi",
        "from_email": "hana.kobayashi@example.com",
        "body": (
            "We're seeing 'connection pool exhausted' errors across all API calls starting at "
            "06:22 UTC. Our production site is effectively down — users cannot log in or load "
            "any data. We have not changed our connection settings. This is a P0 incident for us."
        ),
        "priority": "critical",
        "category": "technical",
        "sentiment": "negative",
        "summary": "Production site down since 06:22 UTC due to connection pool exhaustion with no config changes on the customer's side.",
        "tags": ["connection-pool", "production-down", "p0", "api-failure"],
    },
    {
        "id": "ticket_063",
        "subject": "Cross-tenant data leak — seeing another company's records",
        "from_name": "Bastian Keller",
        "from_email": "bastian.keller@example.com",
        "body": (
            "I just logged into our account and the Customers tab is showing records that clearly "
            "belong to a different company — I can see their client names, emails, and deal values. "
            "This is a serious data privacy breach. I have taken screenshots. Please respond "
            "immediately and tell me what data of ours may have been exposed to others."
        ),
        "priority": "critical",
        "category": "complaint",
        "sentiment": "angry",
        "summary": "Customer reports seeing another tenant's records in their account, indicating a cross-tenant data isolation failure.",
        "tags": ["data-leak", "cross-tenant", "privacy-breach", "critical-security", "escalation"],
    },
    {
        "id": "ticket_064",
        "subject": "CI/CD pipeline broken after your config change",
        "from_name": "Nadia Osei-Bonsu",
        "from_email": "nadia.osei@example.com",
        "body": (
            "Our entire deployment pipeline stopped working after your platform pushed a config "
            "update last night. All webhook triggers are failing with a 401 despite the tokens "
            "being valid. We can't push to production. I need a rollback or a fix immediately — "
            "we have a release scheduled for this afternoon."
        ),
        "priority": "critical",
        "category": "technical",
        "sentiment": "angry",
        "summary": "Platform config update broke customer's CI/CD pipeline with 401 errors on webhook triggers, blocking a scheduled release.",
        "tags": ["ci-cd", "webhook-401", "platform-change", "deployment-blocked", "urgent"],
    },
    {
        "id": "ticket_065",
        "subject": "Enterprise SLA not being honoured — 9-hour wait so far",
        "from_name": "Richard Okafor",
        "from_email": "richard.okafor@example.com",
        "body": (
            "We are on the Enterprise plan which explicitly states a 1-hour response SLA for "
            "critical issues. I submitted a P1 ticket 9 hours ago with zero response. "
            "I am now copying in our account executive and will be requesting a service credit. "
            "This is not what we signed up for."
        ),
        "priority": "critical",
        "category": "general",
        "sentiment": "angry",
        "summary": "Enterprise customer received no response after 9 hours despite a contractual 1-hour SLA on critical tickets.",
        "tags": ["sla-breach", "enterprise", "no-response", "service-credit", "escalation"],
    },
    {
        "id": "ticket_066",
        "subject": "Invoice keeps going to a deactivated email address",
        "from_name": "Silvia Rossi",
        "from_email": "silvia.rossi@example.com",
        "body": (
            "I updated our billing email address three months ago in the account settings, "
            "but invoices are still being sent to the old address which no longer exists. "
            "I've updated it twice since then and the problem persists. Our accounts team "
            "is missing invoices for expense reporting. Can this be fixed permanently?"
        ),
        "priority": "high",
        "category": "billing",
        "sentiment": "negative",
        "summary": "Billing email change not propagating to invoice delivery despite multiple updates over three months.",
        "tags": ["invoice-delivery", "billing-email", "settings-bug", "recurring-issue"],
    },
    {
        "id": "ticket_067",
        "subject": "Bulk contact import via CSV — is this possible?",
        "from_name": "Emeka Nwosu",
        "from_email": "emeka.nwosu@example.com",
        "body": (
            "Hi! We're migrating from another CRM and have about 8,000 contacts to import. "
            "Is there a bulk CSV import tool? I found a mention of it in your docs but couldn't "
            "find the actual feature in the UI. If it exists, can you point me to it? "
            "If not, is it on the roadmap? Would be a huge help."
        ),
        "priority": "high",
        "category": "feature_request",
        "sentiment": "positive",
        "summary": "Customer migrating 8,000 contacts is looking for a bulk CSV import tool referenced in docs but missing from the UI.",
        "tags": ["csv-import", "bulk-upload", "crm-migration", "feature-request"],
    },
    {
        "id": "ticket_068",
        "subject": "Last update broke our reporting workflow entirely",
        "from_name": "Pieter van der Berg",
        "from_email": "pieter.vdberg@example.com",
        "body": (
            "The update you pushed on Thursday changed the column order in exported CSVs with "
            "no warning or changelog entry. Our downstream scripts rely on positional column "
            "indexing and now everything is broken. You've just invalidated months of work. "
            "We need the old format restored or at least a migration guide — today."
        ),
        "priority": "high",
        "category": "complaint",
        "sentiment": "angry",
        "summary": "Silent CSV column reorder in Thursday's update broke customer's downstream processing scripts without any changelog notice.",
        "tags": ["breaking-change", "csv-format", "export-bug", "no-changelog", "churn-risk"],
    },
    {
        "id": "ticket_069",
        "subject": "Search showing stale results — new records not appearing",
        "from_name": "Yemi Adeyemi",
        "from_email": "yemi.adeyemi@example.com",
        "body": (
            "Records added in the last 48 hours are not showing up in search results even after "
            "waiting several hours. The records exist and are visible in the list view, but "
            "searching by name, email, or ID returns nothing. This is affecting our sales team's "
            "ability to follow up on new leads."
        ),
        "priority": "high",
        "category": "technical",
        "sentiment": "negative",
        "summary": "Search index is 48+ hours stale; newly created records are visible in list view but absent from search results.",
        "tags": ["search-indexing", "stale-results", "data-visibility", "sales-impact"],
    },
    {
        "id": "ticket_070",
        "subject": "How do I transfer workspace ownership to a new admin?",
        "from_name": "Miriam Osei",
        "from_email": "miriam.osei@example.com",
        "body": (
            "Our original workspace owner is leaving the company next Friday. I need to transfer "
            "ownership to our new IT lead before then. I found a 'Transfer ownership' option in "
            "settings but it's greyed out. Do I need to contact support to do this, or is there "
            "a prerequisite I'm missing?"
        ),
        "priority": "high",
        "category": "general",
        "sentiment": "neutral",
        "summary": "Customer needs to transfer workspace ownership before a staff departure but the option is greyed out in settings.",
        "tags": ["ownership-transfer", "admin-settings", "offboarding", "access-control"],
    },
    {
        "id": "ticket_071",
        "subject": "Do you offer annual billing with a discount?",
        "from_name": "Arjun Kapoor",
        "from_email": "arjun.kapoor@example.com",
        "body": (
            "Hi, we've been on the monthly Pro plan for 6 months now and are happy with the "
            "product. Do you have an annual billing option? I've seen some SaaS tools offer "
            "15–20% off for committing annually. Would love to know if that's available here."
        ),
        "priority": "medium",
        "category": "billing",
        "sentiment": "neutral",
        "summary": "Satisfied 6-month Pro customer asking about annual billing discount options.",
        "tags": ["annual-billing", "discount", "pro-plan", "retention"],
    },
    {
        "id": "ticket_072",
        "subject": "Love the new API — quick question on cursor pagination",
        "from_name": "Lena Fischer",
        "from_email": "lena.fischer@example.com",
        "body": (
            "Hey team, the new v2 API is a huge improvement — well done! Quick question: "
            "when using cursor-based pagination on /v2/tickets, what's the recommended page "
            "size for high-throughput syncs? I've been using 200 but want to make sure I'm "
            "not going to hit rate limits at scale."
        ),
        "priority": "medium",
        "category": "technical",
        "sentiment": "positive",
        "summary": "Developer praising the new v2 API and asking for recommended page size for cursor pagination at high throughput.",
        "tags": ["api-v2", "pagination", "rate-limits", "developer-question"],
    },
    {
        "id": "ticket_073",
        "subject": "SSO with Google Workspace — is it supported?",
        "from_name": "Mateus Oliveira",
        "from_email": "mateus.oliveira@example.com",
        "body": (
            "Hi! We're about to roll out to our full 150-person team and our IT policy requires "
            "SSO via Google Workspace. Does your platform support Google SSO (OIDC or SAML)? "
            "If so, is there a setup guide? If not, is it planned? It's a potential blocker for us."
        ),
        "priority": "medium",
        "category": "feature_request",
        "sentiment": "positive",
        "summary": "Customer asking about Google Workspace SSO support before rolling out to 150 users; potential adoption blocker.",
        "tags": ["sso", "google-workspace", "oidc", "saml", "enterprise-feature"],
    },
    {
        "id": "ticket_074",
        "subject": "Notification emails landing in spam consistently",
        "from_name": "Aoife Brennan",
        "from_email": "aoife.brennan@example.com",
        "body": (
            "All our automated notification emails from your platform end up in our team's spam "
            "folders. I've whitelisted the sending domain but it hasn't helped. Our email admin "
            "says the SPF and DKIM records look off. Could you check whether your outbound "
            "email config is correctly set up for our domain?"
        ),
        "priority": "medium",
        "category": "complaint",
        "sentiment": "negative",
        "summary": "Notification emails consistently marked as spam; customer's email admin suspects misconfigured SPF/DKIM on the sender's side.",
        "tags": ["email-deliverability", "spam", "spf-dkim", "notifications"],
    },
    {
        "id": "ticket_075",
        "subject": "Onboarding docs don't match the current UI",
        "from_name": "Samuel Odera",
        "from_email": "samuel.odera@example.com",
        "body": (
            "I'm working through the Getting Started guide and several of the screenshots "
            "and menu paths no longer match what I see in the app. Specifically the 'Integrations' "
            "section and the 'Billing' tab look completely different. Makes it hard to follow along. "
            "Is there a more up-to-date version somewhere?"
        ),
        "priority": "medium",
        "category": "general",
        "sentiment": "neutral",
        "summary": "Getting Started guide contains outdated screenshots and menu paths that no longer match the current UI.",
        "tags": ["docs-outdated", "onboarding", "ui-mismatch", "getting-started"],
    },
    {
        "id": "ticket_076",
        "subject": "Need PDF receipts instead of HTML emails for expenses",
        "from_name": "Isabelle Fontaine",
        "from_email": "isabelle.fontaine@example.com",
        "body": (
            "Our finance team needs PDF receipts for all subscription payments for expense "
            "reporting, but we currently only receive HTML emails. Is there a way to get PDF "
            "invoices either automatically or on demand from the billing section?"
        ),
        "priority": "low",
        "category": "billing",
        "sentiment": "neutral",
        "summary": "Customer's finance team requires PDF receipts for expense reporting; currently only HTML emails are sent.",
        "tags": ["pdf-receipt", "invoice-format", "expense-reporting", "billing"],
    },
    {
        "id": "ticket_077",
        "subject": "More flexible date ranges for the analytics reports",
        "from_name": "Tobias Müller",
        "from_email": "tobias.mueller@example.com",
        "body": (
            "The date range picker in analytics only offers preset options (last 7/30/90 days). "
            "I'd love a custom range where I can pick any start and end date. For quarterly "
            "reviews I need to pull non-standard windows that don't fit the presets."
        ),
        "priority": "low",
        "category": "feature_request",
        "sentiment": "positive",
        "summary": "Customer requests a custom date range picker in analytics for non-standard reporting windows beyond the preset options.",
        "tags": ["analytics", "date-range", "custom-filter", "feature-request"],
    },
    {
        "id": "ticket_078",
        "subject": "Thank you — resolved faster than expected",
        "from_name": "Grace Nakamura",
        "from_email": "grace.nakamura@example.com",
        "body": (
            "Just wanted to follow up on ticket #52801 — the integration issue was resolved "
            "much faster than I expected and the fix worked perfectly. Your engineer Priya was "
            "really thorough in her explanation. Great experience overall, thank you!"
        ),
        "priority": "low",
        "category": "general",
        "sentiment": "positive",
        "summary": "Customer praising fast resolution of an integration issue and specifically commending engineer Priya's thoroughness.",
        "tags": ["positive-feedback", "resolved", "agent-praise", "integration"],
    },
    {
        "id": "ticket_079",
        "subject": "Way too many notification emails — unsubscribe isn't working",
        "from_name": "Omar Al-Rashid",
        "from_email": "omar.alrashid@example.com",
        "body": (
            "I'm receiving 15–20 notification emails a day and the preferences page doesn't seem "
            "to save my changes. I've unchecked almost everything and clicked save, but by the "
            "next day I'm back to receiving everything again. This is getting really annoying."
        ),
        "priority": "low",
        "category": "complaint",
        "sentiment": "negative",
        "summary": "Notification preferences not persisting — customer unchecks settings but they reset, resulting in 15–20 emails per day.",
        "tags": ["notifications", "preferences-bug", "email-volume", "settings-not-saving"],
    },
    {
        "id": "ticket_080",
        "subject": "Multi-currency support — any plans?",
        "from_name": "Chiara Esposito",
        "from_email": "chiara.esposito@example.com",
        "body": (
            "We operate across EUR, GBP, and USD and currently have to manage separate accounts "
            "for each currency. A multi-currency billing view in a single account would save us "
            "a lot of admin overhead. Is this something on the roadmap?"
        ),
        "priority": "low",
        "category": "feature_request",
        "sentiment": "neutral",
        "summary": "Customer managing multiple currency accounts requests a unified multi-currency billing view in a single account.",
        "tags": ["multi-currency", "billing", "international", "feature-request", "roadmap"],
    },
]


# ── Display constants ─────────────────────────────────────────────────────────

PRIORITY_ORDER   = ["low", "medium", "high", "critical"]
SENTIMENT_ORDER  = ["positive", "neutral", "negative", "angry"]
CATEGORY_ORDER   = ["billing", "technical", "feature_request", "complaint", "general"]

PRIORITY_ICON  = {"low": "🟢", "medium": "🟡", "high": "🟠", "critical": "🔴"}
SENTIMENT_ICON = {"positive": "😊", "neutral": "😐", "negative": "😟", "angry": "😡"}

SYSTEM_PROMPT = (
    "You are an expert support ticket triager. "
    "Analyze the email below and produce structured triage labels — priority, "
    "category, sentiment, a one-sentence summary, and 2–5 short kebab-case tags. "
    "Pick exactly one value from each constrained field; do not invent new values."
)

PRIMARY_MODEL = "openai/gpt-oss-120b"
FALLBACK_MODEL = "openai/gpt-oss-20b"
RETRY_DELAYS   = [1, 2, 4]


# ── Page config ───────────────────────────────────────────────────────────────

st.set_page_config(
    page_title=APP_NAME,
    page_icon="🎟️",
    layout="wide",
    initial_sidebar_state="expanded",
)


# ── Helpers ───────────────────────────────────────────────────────────────────

def big_caption(text: str) -> None:
    st.markdown(
        f'<p style="font-size: 1.05rem; color: rgba(150,150,150,1); '
        f'line-height: 1.55; margin-top: -8px; margin-bottom: 1rem;">{text}</p>',
        unsafe_allow_html=True,
    )


def compute_overview(tickets: list[dict]) -> dict:
    triaged = [t for t in tickets if t.get("priority")]
    return {
        "total":        len(tickets),
        "by_priority":  dict(Counter(t["priority"]  for t in triaged)),
        "by_category":  dict(Counter(t["category"]  for t in triaged)),
        "by_sentiment": dict(Counter(t["sentiment"] for t in triaged)),
    }


def ordered_df(counts: dict, order: list[str], col_label: str) -> pd.DataFrame:
    """Build a DataFrame ordered by domain convention (not alphabetically)."""
    data = [{col_label: k, "count": counts.get(k, 0)} for k in order]
    return pd.DataFrame(data).set_index(col_label)


def get_api_key() -> str | None:
    try:
        key = st.secrets.get("GROQ_API_KEY")
        if key:
            return key
    except Exception:
        pass
    return os.environ.get("GROQ_API_KEY") or None


# ── Live triage ───────────────────────────────────────────────────────────────

def _call_model(model_name: str, api_key: str, messages: list) -> TriageOutput:
    """Invoke one Groq model with exponential backoff on rate-limit errors."""
    llm   = ChatGroq(model=model_name, api_key=api_key, temperature=0)
    chain = llm.with_structured_output(TriageOutput)
    for attempt in range(len(RETRY_DELAYS) + 1):
        try:
            result = chain.invoke(messages)
            return result if isinstance(result, TriageOutput) else TriageOutput.model_validate(result)
        except Exception as e:
            err = str(e).lower()
            is_rate_limit = "429" in err or "rate" in err or "too many" in err
            if is_rate_limit and attempt < len(RETRY_DELAYS):
                time.sleep(RETRY_DELAYS[attempt])
                continue
            raise
    raise RuntimeError(f"{model_name} retry loop exited without result")


def triage_live(subject: str, body: str, api_key: str) -> TriageOutput:
    """Run the two-model resilience chain used by the connected local stack.

    Uses PRIMARY_MODEL and FALLBACK_MODEL with retries at 1s/2s/4s on 429.
    Uses sync invoke() so no asyncio event-loop gymnastics in Streamlit.
    """
    messages = [
        SystemMessage(content=SYSTEM_PROMPT),
        HumanMessage(content=f"Subject: {subject}\n\nBody:\n{body}"),
    ]
    try:
        return _call_model(PRIMARY_MODEL, api_key, messages)
    except Exception:
        return _call_model(FALLBACK_MODEL, api_key, messages)


# ── Session state ─────────────────────────────────────────────────────────────

if "tickets" not in st.session_state:
    st.session_state.tickets = list(DEMO_TICKETS)

if "last_triage" not in st.session_state:
    st.session_state.last_triage = None


# ── API key detection ─────────────────────────────────────────────────────────

api_key = get_api_key()


# ── Sidebar ───────────────────────────────────────────────────────────────────

with st.sidebar:
    render_sidebar_branding()

# ── Header ────────────────────────────────────────────────────────────────────

st.markdown(
    f'<h2 style="margin-bottom:0.15rem;font-weight:700;">{APP_NAME}</h2>',
    unsafe_allow_html=True,
)
big_caption(APP_DESCRIPTION)
big_caption(
    "Classifies support requests by priority, category, and sentiment via Groq. "
    f"Primary: {PRIMARY_MODEL}; fallback: {FALLBACK_MODEL}. "
    "Includes retries and validated structured output."
)

# ── Global styles (tabs + mobile) ─────────────────────────────────────────────

st.markdown(
    """
    <style>
    /* ── Tab labels — match subheader (h3) size ── */
    div[data-baseweb="tab-list"] button[role="tab"],
    div[data-baseweb="tab-list"] button[role="tab"] p,
    div[data-baseweb="tab-list"] button[role="tab"] span,
    button[data-baseweb="tab"],
    button[data-baseweb="tab"] p {
        font-size: 1.5rem !important;
        font-weight: 700 !important;
        letter-spacing: -0.01em !important;
    }

    /* ── Mobile: stack two-column layouts vertically ── */
    @media (max-width: 768px) {
        [data-testid="column"] {
            width: 100% !important;
            min-width: 100% !important;
            flex: 1 1 100% !important;
        }
        /* Give the metric row room to breathe */
        [data-testid="stMetric"] {
            padding: 0.5rem 0 !important;
        }
        /* Full-width charts */
        [data-testid="stArrowVegaLiteChart"],
        [data-testid="stVegaLiteChart"] {
            width: 100% !important;
        }
        /* Full-width form button */
        [data-testid="stFormSubmitButton"] button {
            width: 100% !important;
        }
    }
    </style>
    """,
    unsafe_allow_html=True,
)

tab_dash, tab_triage = st.tabs(["Support Intelligence Dashboard", "Analyze Request"])


# ── Tab 2: Triage form ────────────────────────────────────────────────────────

with tab_triage:
    st.subheader("Support Request Analysis")
    big_caption(
        "Paste a support email below for AI analysis of its "
        "priority, category, and sentiment. "
        "The result is added to the Support Intelligence Dashboard tab automatically."
    )

    if not api_key:
        st.info(
            "Set `GROQ_API_KEY` in Streamlit secrets (or your `.env` file) to enable live analysis.",
            icon="ℹ️",
        )

    col_form, col_result = st.columns([1, 1], gap="large")

    with col_form:
        with st.form("triage_form", clear_on_submit=True):
            from_input = st.text_input(
                "From (sender name)",
                placeholder="e.g. Priya Nair",
            )
            subject_input = st.text_input(
                "Subject",
                placeholder="e.g. Login broken after password reset",
            )
            body_input = st.text_area(
                "Email body",
                placeholder="Paste the customer email here…",
                height=280,
            )
            submitted = st.form_submit_button(
                "Analyze Support Request ✨",
                type="primary",
                use_container_width=True,  # noqa: deprecated below Streamlit 1.45
                disabled=not api_key,
            )

    with col_result:
        st.subheader("AI Analysis Results")
        if submitted and api_key:
            if not subject_input or not body_input:
                st.warning("Please fill in Subject and Email body.")
            else:
                with st.spinner(f"Analyzing with Groq ({PRIMARY_MODEL}; fallback: {FALLBACK_MODEL})…"):
                    try:
                        result = triage_live(subject_input.strip(), body_input.strip(), api_key)
                        new_id = f"ticket_live_{len(st.session_state.tickets) + 1:03d}"
                        new_ticket = {
                            "id": new_id,
                            "subject": subject_input.strip(),
                            "from_name": from_input.strip() or "Unknown",
                            "from_email": "submitted@resolveiq.example",
                            "body": body_input.strip(),
                            "priority": result.priority,
                            "category": result.category,
                            "sentiment": result.sentiment,
                            "summary": result.summary,
                            "tags": result.tags,
                        }
                        st.session_state.tickets.insert(0, new_ticket)
                        st.session_state.last_triage = result
                    except Exception:
                        st.error("Analysis failed. Check your Groq credentials and model access, then try again.")

        if st.session_state.last_triage:
            r = st.session_state.last_triage
            st.success("Analysis complete")
            st.markdown(
                f"**Priority:** {PRIORITY_ICON.get(r.priority, '')} {r.priority}  \n"
                f"**Category:** {r.category}  \n"
                f"**Sentiment:** {SENTIMENT_ICON.get(r.sentiment, '')} {r.sentiment}"
            )
            st.markdown(f"**Summary:** {r.summary}")
            st.markdown(f"**Tags:** {' · '.join(f'`{tag}`' for tag in r.tags)}")
            st.caption("Switch to the Support Intelligence Dashboard tab to see updated charts.")
        else:
            st.info("Results will appear here after you submit a support request.")


# ── Tab 1: Dashboard ──────────────────────────────────────────────────────────

with tab_dash:

    tickets  = st.session_state.tickets
    overview = compute_overview(tickets)

    # KPI row — priority levels sum to total, making the math legible
    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric("Total requests",  overview["total"])
    col2.metric("🔴 Critical",    overview["by_priority"].get("critical", 0))
    col3.metric("🟠 High",        overview["by_priority"].get("high", 0))
    col4.metric("🟡 Medium",      overview["by_priority"].get("medium", 0))
    col5.metric("🟢 Low",         overview["by_priority"].get("low", 0))

    st.divider()

    # Breakdown charts
    st.subheader("Breakdowns")
    c1, c2, c3 = st.columns(3)
    with c1:
        st.markdown("**By priority**")
        st.bar_chart(ordered_df(overview["by_priority"], PRIORITY_ORDER, "priority"))
    with c2:
        st.markdown("**By category**")
        st.bar_chart(ordered_df(overview["by_category"], CATEGORY_ORDER, "category"))
    with c3:
        st.markdown("**By sentiment**")
        st.bar_chart(ordered_df(overview["by_sentiment"], SENTIMENT_ORDER, "sentiment"))

    st.divider()

    # Ticket table
    st.subheader("Analyzed Requests")
    big_caption(
        f"{len(DEMO_TICKETS)} synthetic support requests with saved analysis results. "
        "Submit your own in the Analyze Request tab to add results to this session."
    )
    st.caption(
        "⚠️ Pre-loaded requests are synthetic — AI-generated for portfolio demonstration purposes only. "
        "No real customer data is used."
    )

    table_rows = []
    for t in tickets:
        subj    = t.get("subject", "")
        summary = t.get("summary", "") or ""
        pri     = t.get("priority", "")
        sent    = t.get("sentiment", "")
        table_rows.append({
            "ID":       t.get("id", ""),
            "Subject":  subj[:65] + ("…" if len(subj) > 65 else ""),
            "From":     t.get("from_name", ""),
            "Priority": f"{PRIORITY_ICON.get(pri, '')} {pri}" if pri else "—",
            "Category": t.get("category", "—"),
            "Sentiment":f"{SENTIMENT_ICON.get(sent, '')} {sent}" if sent else "—",
            "Summary":  summary[:95] + ("…" if len(summary) > 95 else ""),
            "Tags":     ", ".join(t.get("tags", [])),
        })

    st.dataframe(
        table_rows,
        width="stretch",
        hide_index=True,
        column_order=["ID", "From", "Subject", "Priority", "Category", "Sentiment", "Summary", "Tags"],
        column_config={
            "ID":        st.column_config.TextColumn("ID",        width=100),
            "From":      st.column_config.TextColumn("From",      width=130),
            "Subject":   st.column_config.TextColumn("Subject",   width=220),
            "Priority":  st.column_config.TextColumn("Priority",  width=100),
            "Category":  st.column_config.TextColumn("Category",  width=120),
            "Sentiment": st.column_config.TextColumn("Sentiment", width=110),
            "Summary":   st.column_config.TextColumn("Summary",   width=340),
            "Tags":      st.column_config.TextColumn("Tags",      width=200),
        },
    )

    # CSV export includes full email body for offline reference.
    csv_export = pd.DataFrame([
        {
            "id":        t.get("id", ""),
            "subject":   t.get("subject", ""),
            "from_name": t.get("from_name", ""),
            "from_email":t.get("from_email", ""),
            "priority":  t.get("priority", ""),
            "category":  t.get("category", ""),
            "sentiment": t.get("sentiment", ""),
            "summary":   t.get("summary", ""),
            "tags":      ", ".join(t.get("tags", [])),
            "body":      t.get("body", ""),
        }
        for t in tickets
    ]).to_csv(index=False)

    st.download_button(
        label="⬇ Download analyzed requests (CSV)",
        data=csv_export,
        file_name="resolveiq_analyzed_requests.csv",
        mime="text/csv",
    )

    st.divider()
    with st.expander("Architecture notes — what the full stack looks like"):
        st.markdown(f"""
**Connected local stack (Docker / self-hosted):**

| Layer | Tool | Purpose |
|---|---|---|
| Durable store | Postgres 16 | Raw ticket rows (SQLAlchemy async ORM) |
| Analysis cache | Redis — `triage:ticket:{{id}}` | LLM labels per ticket, 7-day TTL |
| Read aggregate | Redis — `triage:overview` | Pre-computed counts, 24-hour TTL |
| API | FastAPI + Uvicorn | REST endpoints with structured I/O |
| Dashboard | Streamlit | Cached overview plus a PostgreSQL/Redis request sample |

**LLM resilience chain:**
```
Support request → {PRIMARY_MODEL}
             → 429? retry 1s / 2s / 4s
             → still failing? → {FALLBACK_MODEL}
                                    → same retry schedule
                                    → TriageOutput (Pydantic-validated)
```

**Standalone demo (`streamlit_app.py`):**
No Docker required — {len(DEMO_TICKETS)} synthetic requests with saved results are included.
Live analysis uses Groq with retries and model fallback when `GROQ_API_KEY` is configured.
New results are session-only and reset when the browser session is reloaded.
The connected dashboard (`dashboard.py`) reads PostgreSQL + Redis directly; it does not call FastAPI.
        """)

    st.caption(
        "ResolveIQ · Standalone demo · Built with Groq · LangChain · Pydantic · Streamlit"
    )
