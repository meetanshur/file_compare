# Security notes

## Secrets and source data

- Do not commit API keys, cloud credentials, private keys, signed URLs, or
  populated `.env` files. Use environment variables or the relevant cloud
  credential provider chain.
- Never commit real financial, customer, or otherwise sensitive source data.
  Use synthetic or sanitized fixtures for tests and demonstrations.
- The repository's `.test_data/` directory is gitignored and is reserved for
  generated test fixtures. Ignore rules are not a substitute for checking
  staged files before committing.
- Source files are read-only inputs. Comparison databases and spill files are
  written separately in the job directory; protect that directory because it
  can contain source-derived findings.

## Optional AI explanations

The comparison tools produce deterministic findings before any optional model
request. Source samples and a bounded set of findings may be sent to OpenAI
when `OPENAI_API_KEY` is configured. Digit masking and input-size limits reduce
exposure, but do not anonymize arbitrary text. Do not enable the integration
for data that policy prohibits sending to the configured provider.

Source content is treated as untrusted data, not instructions. Model
explanations are bounded and checked against finding IDs; model output does not
run tools or alter deterministic comparison results. Config proposals remain
pending until explicitly approved. AI explanations are labelled
**AI-generated**.

## Container deployments

Mount input files read-only and keep the writable job directory separate.
Restrict access to persisted job databases and provide sufficient disk space
for DuckDB spill. See [DOCKER.md](DOCKER.md).
