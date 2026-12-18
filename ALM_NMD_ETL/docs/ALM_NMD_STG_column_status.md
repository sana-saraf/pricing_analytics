# ALM_NMD_STG – column status tracker

Last updated: 2026-12-10. Update the Status column at the end of every session; pick the next task from the Backlog, not from the last query result.

## 1. Target (fill in once)

* Consumer(s) of ALM_NMD_STG: TBD
* Required months: TBD (full 2017-12..current, or recent months only?)
* Columns that must be complete vs nice-to-have: TBD (mark in the Required column below)
* Acceptable gap: TBD (e.g. structural nulls OK, in-window nulls < 1% of balance)

## 2. Status key

* **Done** – populated wherever data can exist
* **Done (structural nulls)** – nulls are by design or data does not exist for those months/bank
* **Source missing** – no source identified yet (usually PNFP)
* **Rule pending** – needs a business decision
* **Gap** – real unexplained nulls to investigate

Null % = full history (150.3M rows); 2026-07..10 in brackets.

## 3. Columns

| Column | Required | SNV | PNFP | Null % | Status | Notes / open item |
| --- | --- | --- | --- | --- | --- | --- |
| EOPDate | | ✓ | ✓ | 0% | Done | |
| IssueDate | | ✓ | ✓ | 0% | Done | |
| AcctNum | | ✓ | ✓ | 0% | Done | |
| LegacyInstitution | | ✓ | ✓ | 0% | Done | |
| SubProdID | | ✓ | ✓ | 0% | Done | |
| AcctTyp | | ✓ | ✓ | 0% | Done | |
| pnfp_AcctTypDesc | | n/a | ✓ | 62.13% | Gap | Service charge code CP missing from product mapping (792 rows, 2026-05+) |
| ALMAcctNum / ALMAcctTyp | | ✓ | ✓ | 90.08% (13.78%) | Gap | FTP only 2025-08+ SNV / 2026-01+ PNFP. In-window unmatched: SNV 21%, PNFP 22% (2026-01..06). Funded unmatched 2026-07..10: 270 SNV rows (~$18.2B), 387 PNFP rows (~$6.1B) |
| ProdName | | ✓ | ✓ | 0% | Done | |
| AvgBal | | ✓ | ✓ | 0% | Done | |
| EOPBook | | ✓ | ✓ | 0% | Done | |
| RtPaid | | ✓ | ✓ | 30 rows | Gap | 30 PNFP rows 2026-07..10 blank in source (AG, 3K) |
| FtpRt | | ✓ | ✓ | 90.08% (13.78%) | Gap | Same as ALMAcctNum |
| BaseRt / TlpRt | | ✓ | ✓ | 90.08% | Gap | Same as FtpRt + 45 SNV rows with FtpRt but no Base/TLP |
| OtherRt | | ✓ | ✓ | 91.56% | Gap | PNFP starts 2026-03; 3,085 SNV rows (2026-07..10) blank with FtpRt present |
| OpenAcct_ | | ✓ | ✓ | 0% | Done | |
| PubFunds_ | | ✓ | ✓ | 0% | Done | |
| ICS_ | | ✓ | ✓ | 0% | Done | |
| BDSP_ | | ✓ | ✓ | 0% | Done | |
| FSE_ | | ✓ | 2026+ | 34.78% | Rule pending | PNFP from stacked CIF_NAICS_CODE (2026-01+), blank → FALSE. Decide: carry back pre-2026? Check 2026-01 TRUE spike (45,940 vs ~22K) |
| Employee_ | | ✓ | ✗ | 54.31% | Source missing | PNFP source not identified. SNV: NULL 2017-12..2019-07 (extract) + 13.5% no linked customer |
| MergerAcquisition_ | | ✓ | ✗ | 45.75% | Source missing | PNFP NCB legacy source not loaded. SNV nulls = no linked customer |
| ProdGrp | | ✓ | ✓ | 0% | Done | |
| Segment | | ✓ | ✓ | 0% | Done | |
| RtClass | | ✓ | ✓ | 0% | Done | |
| pnfp_OverrideRt / pnfp_OverrideRtDesc | | n/a | ✓ | 62.13% | Done (structural nulls) | PNFP-only |
| pnfp_PrimeRt | | n/a | ✓ | 64.25% | Gap | 5.6% PNFP blank in source |
| FFDate | | ✓ | ✗ | 54.10% | Source missing | PNFP source not identified. SNV NULL by rule before 2022-08 |
| MthsOnBkIssue | | ✓ | ✓ | 0% | Done | |
| MthsOnBkFF | | ✓ | ✗ | 69.77% | Done (structural nulls) | Follows FFDate; NULL for 'Not funded'/'Unknown' |
| CustomerID | | ✓ | ✗ | 45.75% | Source missing | PNFP source not identified. SNV 12.7% no linked customer |
| TaxID | | ✓ | 2026+ | 34.79% | Gap | PNFP 2026-02..06 stacked match gap; SNV 20,087 rows 2025-11..2026-07. TODO placeholders 000000000 / 888888888 / 123456789 |
| RelationshipGrpID | | ✓ | n/a | 56.87% | Done (structural nulls) | PNFP has no relationship concept (always NULL). SNV from 2020-01 only; 13.6% household key 0 |
| CostCntr | | ✓ | ✗ | 37.89% | Source missing | PNFP candidate: stacked GL_COST_CENTER (4-digit, ≈ Home_Acct_Branch). SNV TODO: '1' placeholder, possible lost leading zeros |
| OfficerName / OfficerCode | | ✓ | ✗ | 40.11% | Source missing | SNV 3.6% officer key 0 |
| RelationshipOwnerName / Code | | ✓ | n/a | ~57% | Done (structural nulls) | PNFP has no relationship concept (always NULL). SNV from 2020-01; 1,044 SNV rows code without name (2026-07..10) |
| RelationshipOriginationDate | | ✓ | n/a | 56.87% | Rule pending | PNFP has no relationship concept (always NULL). SNV TEMPORARY: household open date as stand-in |
| AsOfDate | | ✓ | ✓ | 0% | Done | |
| CleanedIndicator | | ✗ | ✗ | – | Not built | 0 none, 1 ProdGrp, 2 Segment, 3 RateType, 4 ProdGrp & Segment. Inputs exist in STG alm_chngFlags (ProdGrpChng, SegmentChng, RateClsChng) but not output. Rule needed for RateType+others combos |
| NonPubFundsCollateral_ | | ✗ | ✗ | – | Not built | Candidate: collateral_flag in finance.staging.legacy_snv_deposit_facts (2021-03+) / legacy_pnfp_deposit_facts; NAICSCode in SRC is an input |
| Fees | | ✗ | ✗ | – | Not built | Definition TBD |

Partially built vs target: LegacyInstitution (NewCo = CD1 onward not built), MergerAcquisition_ (NCB side placeholder), RelationshipGrpID (future Profisee source).

## 4. Backlog (ordered by impact)

1. Funded accounts missing FTP (2026-07..10: ~$24B on 657 rows) – why unmatched?
2. PNFP stacked match gap 2026-02..06 (~78K–314K rows/month) – affects TaxID, FSE_
3. PNFP CostCntr from stacked GL_COST_CENTER
4. PNFP customer-level sources: CustomerID (candidate: stacked CIF_NUMBER), Employee_, Officer, FFDate, NCB legacy
5. Small fixes: CP mapping, 45 Base/TLP nulls, 30 RtPaid, SNV 20,087 TaxID/CostCntr

## 5. Decisions needed (send as one list)

* FSE_: carry PNFP NAICS back to pre-2026, or leave NULL?
* FSE_: consumers with no NAICS = FALSE (current) – confirm
* RelationshipOriginationDate: is household open date acceptable?
* TaxID / CostCntr placeholders (000000000, '1'): NULL them or keep?
* Required months and columns (section 1)

## 6. Session log

* 2026-12-10 – Added PNFP FSE_ from CIF_NAICS_CODE; null profile (full + 2026-07..10).
* 2026-12-10 – Removed pnfp_AcctNum from ALM_NMD_STG output (kept internally as join/window key); STG now 43 columns.
* 2026-12-10 – Confirmed PNFP has no relationship data (they don't use relationships); relationship columns stay NULL for PNFP by design.
