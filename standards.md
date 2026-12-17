# HMS Mutator standards review

Reviewed the proposed [Cloud Compute standards](https://github.com/USACE-Cloud-Compute/cc-standards/blob/cc50e8b/standards.md)
and [styles](https://github.com/USACE-Cloud-Compute/cc-standards/blob/cc50e8b/styles.md)
at `cc50e8b`. No adopted revision was found in this clone.

| Draft guidance | Evidence and open work |
| --- | --- |
| STD-DOC-001, 002, 007 | README covers the seven dispatch cases. Basin selection and full simulation have synthetic runs. |
| STD-WIRE-001 to 005 | The draft requires all four payload collections. SDK 7fa12ab571fd accepts omitted slices. The draft action schema requires name and allows type to be omitted. This dispatcher needs type, while SDK RunActions uses name. The example supplies both. |
| STD-PLG-020 to 024 | Structured entry point and nonzero exits. Legacy action prints and SDK fatal attribute getters still need review. |
| STD-PLG-030 to 036 | Check runtime volume permissions, native library compatibility on both architectures and measured resources before release. |
| STD-TST-001 to 006 | Basin and simulation checks cover exact output bytes and selected failures. See [baseline notes](testdata/README.md). Model fixtures, coverage and hosted check status remain open. |
