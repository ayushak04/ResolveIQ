"""Shared presentation-only branding for the two Streamlit applications."""

from html import escape
from urllib.parse import urlsplit

import streamlit as st


APP_NAME = "ResolveIQ"
APP_DESCRIPTION = "AI-Powered Customer Support Intelligence & Request Management"
# TODO: Configure HTTPS profile URLs and use official brand assets only if permitted.
GITHUB_PROFILE_URL = ""
LINKEDIN_PROFILE_URL = ""


def _profile_link_attributes(url: str) -> str:
    try:
        profile = urlsplit(url)
    except ValueError:
        return ' role="link" aria-disabled="true"'
    if profile.scheme == "https" and profile.hostname and profile.username is None:
        return f' href="{escape(url, quote=True)}" target="_blank" rel="noopener noreferrer"'
    return ' role="link" aria-disabled="true"'


def render_sidebar_branding() -> None:
    """Render branding and optional profile links within the caller's sidebar."""
    st.markdown(
        f'<p style="font-weight:600;font-size:1.05rem;margin-bottom:2px;">🎟️ {APP_NAME}</p>',
        unsafe_allow_html=True,
    )
    st.caption(APP_DESCRIPTION)
    st.divider()
    github_link = _profile_link_attributes(GITHUB_PROFILE_URL)
    linkedin_link = _profile_link_attributes(LINKEDIN_PROFILE_URL)
    st.markdown(
        f"""
        <div style="display:flex;gap:20px;align-items:center;justify-content:center;padding:4px 0;">
          <a{github_link}
             style="color:#e6edf3;text-decoration:none;opacity:0.9;transition:opacity .15s;"
             title="GitHub profile" aria-label="GitHub profile"
             onmouseover="this.style.opacity='1'" onmouseout="this.style.opacity='0.9'">
            <svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16" width="26" height="26"
                 fill="none" stroke="currentColor" stroke-width="1.1" stroke-linecap="round"
                 stroke-linejoin="round" aria-hidden="true" focusable="false">
              <rect x="1.25" y="2.75" width="13.5" height="10.5" rx="2"/>
              <path d="M4.5 6.1 6.4 8 4.5 9.9 M8.3 9.9h3.3"/>
            </svg>
          </a>
          <a{linkedin_link}
             style="color:#0A66C2;text-decoration:none;opacity:0.95;transition:opacity .15s;"
             title="LinkedIn profile" aria-label="LinkedIn profile"
             onmouseover="this.style.opacity='1'" onmouseout="this.style.opacity='0.95'">
            <svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" width="26" height="26"
                 fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round"
                 stroke-linejoin="round" aria-hidden="true" focusable="false">
              <rect x="2.5" y="4.25" width="19" height="15.5" rx="2.5"/>
              <circle cx="8.3" cy="10" r="1.75"/>
              <path d="M5.5 15c.4-1.35 1.45-2 2.8-2s2.4.65 2.8 2 M14 9.5h4 M14 13h4 M14 16h2.4"/>
            </svg>
          </a>
        </div>
        """,
        unsafe_allow_html=True,
    )
