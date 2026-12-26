# Changelog

## 1.1 — revision of the manuscript

Analysis only. No run was added or changed, and `data/ec2-runs.csv`,
`data/laptop-runs.csv` and the run-level tables (`table3`–`table6` CSVs) are
byte-identical to 1.0.

Added

- `analysis/per_message.py`: slowed service time, completion rate and the
  fill-phase regression per run; lateness of dead work per configuration.
- `analysis/fluid_model.py`: cohort simulation of the fluid model and the two
  closed forms of Equation 5, compared with the measurements (Table A1).
- `analysis/derived.py`: Table A2 and the figures quoted in Sections 5.1, 5.5
  and 5.7 — the 76.4% ceiling, k0, the split of the 0.16 s under
  reject-publish, rank correlations between the testbeds, K3 and K7.
- `analysis/kafka_segments.py`: size of the steps of Kafka retention (Section 5.4).
- `analysis/figdata.py`, `analysis/make_figures.py` and `data/figdata.json`:
  Figures 1–6 and A1 in one style, redrawn without the 1.2 GB dataset.
- `data/tables/`: `tableA1_model_check.csv`, `tableA2_derived.csv`,
  `service_and_fill_ec2.csv`, `lateness_ec2.csv`.

Changed

- `figures/`: the files are now `Figure_1_harness` … `Figure_A1_drain`; the
  `fig1_backlog` … `fig6_slack` files of 1.0 are removed. The data behind the
  figures is unchanged.
- README: the 0.16 s under reject-publish is explained; K3 and K7 are reported
  in the paper; the table of sources lists Tables A1, A2, Equation 5 and the
  numbers quoted in the text.
- Table numbers in the READMEs and the data dictionary follow the submitted
  manuscript, which adds a positioning table as Table 1, so Tables 3–7 of the
  earlier draft are Tables 4–8. CSV file names are unchanged. The manuscript
  title in `README.md` and `CITATION.cff` is updated, and `venv/` is ignored.
- `harness/produce.go`: removed an unused `os` import that stopped
  `go build` and `go vet`; the compiled harness behaves as before.
- `requirements.txt`: numpy and pandas for the two scripts that read the
  per-message records.

The Zenodo dataset of per-message records is unchanged.
