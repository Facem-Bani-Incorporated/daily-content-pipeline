from typing import Optional
from pydantic_settings import BaseSettings  # <--- Aceasta este linia salvatoare
from pydantic import ConfigDict, field_validator

# Default LLM provider + model. All providers below speak the OpenAI-compatible API,
# so the pipeline talks to one client (core/llm.py) and only these env vars change.
DEFAULT_PROVIDER = "groq"
DEFAULT_MODEL = "openai/gpt-oss-120b"


class Settings(BaseSettings):
    model_config = ConfigDict(env_file=".env", env_file_encoding='utf-8', extra='ignore')

    # Core
    WIKI_BASE_URL: str = "https://en.wikipedia.org/api/rest_v1"
    USER_AGENT: str = "DailyHistoryApp/2.0 (contact@yourdomain.com)"

    # ── LLM provider ────────────────────────────────────────────────
    # Groq only. The pipeline ran on Gemini via Vertex until Sept 2026, when Google
    # blocked the project over billing mid-run and every call came back 403. Keeping
    # the other providers around was mostly a way to end up back on one of them by
    # accident, so they are gone.
    AI_PROVIDER: str = DEFAULT_PROVIDER
    AI_MODEL: str = DEFAULT_MODEL
    AI_BASE_URL: Optional[str] = None  # override the provider's default base URL if ever needed

    # Legacy "thinking budget" lever, kept for call-site compatibility. It no longer sets
    # a token budget; it only flags which calls are accuracy-critical (budget > 0 →
    # discovery/ranking) so those get reasoning while creative/mechanical calls don't.
    AI_THINKING_BUDGET: int = 2000
    # Reasoning effort for discovery/ranking (budget > 0): "low" | "medium" | "high".
    # These calls must reason about which events truly fall on a date, else the model
    # hallucinates and the Wikipedia validator rejects everything. Creative calls skip
    # reasoning entirely. Ignored by providers/models that don't support it (e.g. gpt-4o-mini).
    # Back to "medium" once the pipeline moved to Groq. This was dropped to "low" for a
    # day to cut a Gemini bill where reasoning tokens were the largest line item; that
    # pressure is gone, and low effort here is a false economy anyway — these are the
    # discovery and ranking calls, and a hallucinated date is rejected by the Wikipedia
    # validator, which costs a full regeneration and a thinner day of content.
    #
    # Creative and mechanical calls never reach this: they pass thinking_budget=0 and
    # get the provider's idle effort instead.
    AI_REASONING_EFFORT: str = "medium"
    # Hard cap on max output tokens per request. On Gemini/Vertex reasoning tokens count
    # against this, so discovery (medium reasoning + a long list) needs generous room —
    # Vertex limits are high. Lower it only for a tight tokens-per-minute tier (Groq free).
    #
    # Raised from 16384 after the parallel-universe generator spent a week being silently
    # truncated at the old ceiling: a cut-off response is repaired into valid JSON, so it
    # looks like a short answer rather than a clipped one, and every tree was rejected as
    # too small. gemini-2.5-flash allows 65535 out; this leaves headroom without inviting
    # runaway generations. Callers still pass their own max_tokens — this only stops the
    # ones that legitimately need room from being clipped. Check this against the model's
    # own completion limit on Groq; gpt-oss will refuse a ceiling it cannot honour.
    AI_MAX_COMPLETION_TOKENS: int = 40960

    # Where each run reports what it cost, for the owners' statistics page. The token is
    # PostHog's public, write-only one, the same the app and the site ship. Empty turns it off.
    POSTHOG_PROJECT_TOKEN: str = "phc_pSMS9UwJ6WknXf3iMRQ9P83mrELnUNqJeyHXwHGPqHMG"

    # Tokens per minute the account is allowed. Groq counts input + max_tokens against
    # this and refuses the whole request with a 413 rather than queueing it, so the
    # client paces itself in core/llm.py. 8000 is the free tier; raise it with the tier.
    # 0 disables pacing entirely.
    # 0 = do not pace until the provider says otherwise. core/llm.py reads the real
    # ceiling out of the first rate-limit error ("tokens per minute (TPM): Limit 8000")
    # and paces against that, so an unset variable self-corrects instead of pinning a
    # Dev-tier account to free-tier speed. Set it explicitly to skip the discovery.
    AI_TPM_LIMIT: int = 0

    # Hard ceiling on what one run may bill, in USD. Groq prices in dollars, so the
    # budget is kept in dollars and converted at the door: 0.32 USD is about EUR 0.30
    # at 1.07 USD/EUR. Adjust the number, not the currency.
    #
    # The brake lives in core/llm.py and has two levels — the extras (Parallel
    # Universes, Long Reads) stop at 60% of this, the essential content spends up to
    # 100%. Set to 0 to disable the cap entirely.
    #
    # Note this is per RUN, and one run currently produces three dates (today, tomorrow,
    # the day after). Raise it if you want every date to get its own game.
    AI_DAILY_BUDGET_USD: float = 0.32

    # The only API key the pipeline needs.
    GROQ_API_KEY: Optional[str] = None
    CLOUDINARY_CLOUD_NAME: str
    CLOUDINARY_API_KEY: str
    CLOUDINARY_API_SECRET: str

    # Java Bridge
    JAVA_BACKEND_URL: str
    INTERNAL_API_SECRET: str

    # Database
    DATABASE_URL: Optional[str] = None
    MAX_CANDIDATES_FOR_AI: int = 200

    @field_validator("AI_MODEL", mode="before")
    @classmethod
    def force_supported_model(cls, v: Optional[str]) -> str:
        # A stale AI_MODEL from a previous provider would be sent to the current one,
        # which rejects it on every call. Coerce the clearly-foreign names back to the
        # default so a leftover Railway variable cannot silently break a run.
        #
        # This list is the wrong way round if you switch providers and forget it: it
        # used to coerce "openai/gpt-oss*", which meant setting the Groq model in env
        # silently put you back on Gemini. Whatever the current default is, the names
        # coerced here must be the *other* providers'.
        if not v:
            return DEFAULT_MODEL
        low = str(v).lower()
        foreign = ("claude", "haiku", "gemini", "google/", "gpt-4", "gpt-3")
        if any(low.startswith(f) or f in low for f in foreign):
            return DEFAULT_MODEL
        return v

    @field_validator("JAVA_BACKEND_URL")
    @classmethod
    def clean_url(cls, v: str) -> str:
        # Eliminăm slash-ul de la final dacă există
        return v.rstrip('/')

    @field_validator("DATABASE_URL", mode="before")
    @classmethod
    def fix_postgres_protocol(cls, v: Optional[str]) -> Optional[str]:
        if not v or "asyncpg" in v:
            return v
        # Railway dă postgres://, noi avem nevoie de driverul async
        return v.replace("postgres://", "postgresql+asyncpg://", 1).replace("postgresql://", "postgresql+asyncpg://", 1)

config = Settings()