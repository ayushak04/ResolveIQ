# Seed data and demo samples

The local seed dataset contains 300 tickets in six files, `batch_1.json` through
`batch_6.json`. The project provenance notes describe the tickets as AI-generated
and revised to vary tone and subject matter. The six seed batches remain
excluded from publication.

The seed loader expects all six files under `data/`, so a fresh checkout cannot run it
with the held batches. Existing local datasets and the loader retain their
current filenames and behavior.

| Batch | Records | Theme |
|---|---:|---|
| 1 | 50 | Routine support |
| 2 | 50 | Escalations |
| 3 | 50 | Feature requests |
| 4 | 50 | Basic usage questions |
| 5 | 50 | Urgent incidents |
| 6 | 50 | Enterprise requests |

The owner confirms that all support tickets used in ResolveIQ to date are
synthetic and that no real customer tickets or datasets were used. This
provenance is owner-confirmed. Independent verification was not performed.

The standalone Streamlit demo ships with 50 embedded tickets and saved
analysis results. It can display them without accessing the local seed batches
or calling Groq. Some embedded tickets share source text with a held seed
batch. Embedded sender addresses use the reserved example.com domain.

Live analysis sends the submitted subject and body to Groq. CSV exports can
contain full message text and contact fields, so keep them local unless their
release has been approved.
