# HMS Mutator standards review

Reviewed the proposed [Cloud Compute standards](https://github.com/USACE-Cloud-Compute/cc-standards/blob/cc50e8b/standards.md)
and [styles](https://github.com/USACE-Cloud-Compute/cc-standards/blob/cc50e8b/styles.md)
at `cc50e8b`. No adopted revision was found in this clone.

| Draft guidance | Evidence and open work |
| --- | --- |
| STD-DOC-001, 002, 007 | README covers the seven dispatch cases. Only basin selection has a synthetic run. |
| STD-WIRE-001 to 005 | The draft requires all four payload collections. SDK 7fa12ab571fd accepts omitted slices. The draft action schema requires name and allows type to be omitted. This dispatcher needs type, while SDK RunActions uses name. The example supplies both. |
| STD-PLG-020 to 024 | Structured entry point and nonzero exits. Legacy action prints and SDK fatal attribute getters still need review. |
| STD-PLG-030 to 036 | Check runtime volume permissions, native library compatibility on both architectures and measured resources before release. |
| STD-TST-001 to 003 | The basin regression checks exact bytes and failures. Model fixtures, coverage and hosted check status remain open. |
