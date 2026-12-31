# Changelog

## Unreleased

## v0.1.0

December 31, 2026

Tidepool is an open-source, two-way bridge between atproto and ActivityPub, connecting Coves with communities across the fediverse.

### Federation

- Bring Lemmy and PieFed communities into Coves through atproto repositories.
- Allow Coves users to post, comment, share images and vote in federated communities.
- Allow public, native Coves communities to participate in ActivityPub as followable Groups when native community federation is enabled.
- Exchange bot badges with Lemmy and PieFed.

### Community coverage

- Expand the default bridge follow list to include communities from `slrpnk.net`, `ttrpg.network` and `r1b.it`.
- Publish bridged community statistics for discovery and ranking in Coves.

### Reliability and interoperability

- Respect atproto relay limits when publishing records and repository commits.
- Improve handling of malformed content, oversized media and failed content restorations.
- Preserve existing posts when an incoming edit or restoration cannot be processed.
- Bound processing of Markdown, HTML and AVIF images.
- Improve recovery from failed federation events.
