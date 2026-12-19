## Description

**Linear**: AI-XXX

### Change Type  

- [ ] Major (breaking changes, significant new features)
- [ ] Minor (new features, enhancements, backward compatible)
- [ ] Patch (bug fixes, small improvements, no new features)

### Summary

Describe what has changed and why.

## Testing

- [ ] Tested with Cursor AI desktop (`Streamable-HTTP` transports)

### Optional testing
- [ ] Tested with Cursor AI desktop (all transports)
- [ ] Tested with claude.ai web and `canary-orion` MCP (`Streamable-HTTP`)
- [ ] Tested with In Platform Agent on `canary-orion`
- [ ] Tested with RO chat on `canary-orion`

## Checklist

- [ ] Self-review completed
- [ ] Unit tests added/updated (if applicable)
- [ ] Integration tests added/updated (if applicable)
- [ ] Project version bumped according to the change type
- [ ] Documentation updated (if applicable)

---
## Freeze 2027-01 (pull requests into `integration/freeze-2027-01`)

Class:
Switch:
Tests:

<!-- Class: A = unreachable code, B = behind a switch that is off by default, C = live on deploy
(class C goes to the contract branch, not here). Switch: its name and default, or `none` for A.
Tests: for class B, the test with the switch off (behaviour is today's) and the test with it on.
The "Freeze PR fields" check fails when a line is missing. -->
