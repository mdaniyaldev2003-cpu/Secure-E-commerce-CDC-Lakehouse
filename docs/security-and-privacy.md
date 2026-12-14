# Security and privacy notes

- The Olist public dataset and generated CDC demo values are separate from real customer systems. Do not infer that the dataset includes real contact details.
- `cdc_demo_events` uses synthetic-only identity/contact samples ending in reserved `.test` email domain.
- Bronze stores raw CDC payloads, including test PII. Keep Bronze restricted and do not publish `storage/` to GitHub.
- The Silver streaming job masks `full_name`, email, phone and a Pakistani CNIC-like synthetic field. Presidio patterns are regex-based and intentionally narrow for the synthetic test. This is a demonstration, not a complete privacy/compliance control. Real deployments need domain-specific recognizers, policy review, access control, encryption, retention controls and human validation.
- `.env`, AWS keys, CSV data, checkpoints and Delta files are Git-ignored.
