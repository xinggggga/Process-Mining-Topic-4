"""Reproduce descriptive analysis of the completed ten-minute evaluation batch."""

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy.stats import spearmanr

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "model_artifacts/evaluation-existing-10min-20261129/records"
OUT = ROOT / "analysis_artifacts/evaluation-10min-20261201"
METRICS = ["token_fitness", "token_precision", "alignment_fitness", "alignment_precision"]


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    data = json.loads((SOURCE / "run_info.json").read_text())
    current = data["run"]["evaluation"]["evaluation_id"]
    df = pd.read_csv(SOURCE / "results.csv")
    logs = pd.read_csv(ROOT / "feature_artifacts/results.csv")
    folder = ROOT / "feature_artifacts/process_models-409-20261129"
    mapping = pd.read_csv(folder / "model_mapping.csv")
    features = pd.read_csv(folder / "results.csv")
    df["sha256"] = df.model_hash.str.removeprefix("sha256:")
    df = df.merge(mapping[["dataset", "model_file", "sha256", "structural_group"]],
                  on=["dataset", "model_file", "sha256"], how="left", validate="one_to_one")
    model_cols = list(features.columns[8:30])
    df = df.merge(features[["structural_group"] + model_cols],
                  on="structural_group", how="left", validate="many_to_one")
    log_cols = list(logs.columns[4:21])
    df = df.merge(logs[["dataset_id", "dataset_content_hash"] + log_cols],
                  left_on=["dataset", "dataset_hash"], right_on=["dataset_id", "dataset_content_hash"],
                  how="left", validate="many_to_one")
    assert len(df) == len(data["experiments"]) == 433
    assert df[model_cols + log_cols].notna().all().all(), "Feature hash join incomplete"
    df["all_four_completed"] = df[[m+"_status" for m in METRICS]].eq("completed").all(axis=1)
    df["alignment_pair_completed"] = df[[m+"_status" for m in METRICS[2:]]].eq("completed").all(axis=1)
    df["alignment_f1"] = 2*df.alignment_fitness*df.alignment_precision/(df.alignment_fitness+df.alignment_precision)
    df.to_csv(OUT / "all_models_with_features.csv", index=False)
    full = df[df.all_four_completed].copy()
    full.sort_values(["dataset", "algorithm", "parameters"]).to_csv(OUT / "all_four_success.csv", index=False)
    df[df.alignment_pair_completed].sort_values("alignment_f1", ascending=False).to_csv(OUT / "alignment_ranked.csv", index=False)

    grouped = []
    for group in ["dataset", "algorithm"]:
        for label, rows in df.groupby(group):
            row = {"group": group, "name": label, "models": len(rows),
                   "all_four_success": int(rows.all_four_completed.sum()),
                   "unique_full_structures": rows.loc[rows.all_four_completed, "structural_group"].nunique()}
            for m in METRICS[2:]:
                for status in ["completed", "timeout", "error"]:
                    row[m+"_"+status] = int(rows[m+"_status"].eq(status).sum())
                row[m+"_median_score_full"] = rows.loc[rows.all_four_completed, m].median()
                row[m+"_median_runtime_success"] = rows.loc[rows[m+"_status"].eq("completed"), m+"_runtime_seconds"].median()
            grouped.append(row)
    groups = pd.DataFrame(grouped)
    groups.to_csv(OUT / "group_summary.csv", index=False)
    pd.crosstab(full.dataset, full.algorithm).to_csv(OUT / "all_four_by_dataset_algorithm.csv")
    distribution = []
    for scope, rows in [("all_available", df), ("all_four_success", full),
                        ("all_four_unique_structure", full.drop_duplicates("structural_group"))]:
        for m in METRICS:
            v = rows.loc[rows[m+"_status"].eq("completed"), m]
            distribution.append({"scope": scope, "metric": m, "n": len(v), "mean": v.mean(),
                                 "std": v.std(), "min": v.min(), "q25": v.quantile(.25),
                                 "median": v.median(), "q75": v.quantile(.75), "max": v.max(),
                                 "lt_0.5": int((v < .5).sum()), "ge_0.9": int((v >= .9).sum())})
    pd.DataFrame(distribution).to_csv(OUT / "score_distribution.csv", index=False)

    # Long table retains original per-metric provenance, loading and timeout budgets.
    long = []
    for exp in data["experiments"]:
        for metric, value in exp["metrics"].items():
            long.append({"dataset": exp["dataset_id"], "model_file": exp["model_file"], "metric": metric,
                         "status": value["status"], "value": value.get("value"), "runtime": value.get("runtime"),
                         "total_runtime": value.get("total_runtime"), "log_load_runtime": value.get("log_load_runtime"),
                         "model_load_runtime": value.get("model_load_runtime"),
                         "evaluation_id": value.get("evaluation_id"),
                         "current_batch": value.get("evaluation_id") == current,
                         "limit_seconds": value.get("settings", {}).get("time_limit_seconds"),
                         "error": value.get("error")})
    long = pd.DataFrame(long).merge(df[["dataset", "model_file", "algorithm"]+log_cols+model_cols],
                                    on=["dataset", "model_file"], how="left", validate="many_to_one")
    long.to_csv(OUT / "metrics_with_provenance.csv", index=False)

    # Censored observations are capped worker times, not completed runtimes.
    # Only current-batch observations share the declared 600 second budget.
    runtime_summary, correlations, contrasts, controlled = [], [], [], []
    for metric in METRICS:
        rows = long[long.metric.eq(metric)]
        ok = rows[rows.status.eq("completed")]
        runtime_summary.append({"metric": metric, "completed": len(ok),
                                "timeout": int(rows.status.eq("timeout").sum()),
                                "error": int(rows.status.eq("error").sum()),
                                "median_compute_seconds": ok.runtime.median(),
                                "p90_compute_seconds": ok.runtime.quantile(.9),
                                "max_compute_seconds": ok.runtime.max(),
                                "current_batch_success": int((ok.current_batch).sum()),
                                "reused_success": int((~ok.current_batch).sum()),
                                "current_success_median_compute": ok.loc[ok.current_batch, "runtime"].median(),
                                "current_success_max_compute": ok.loc[ok.current_batch, "runtime"].max()})
        if not metric.startswith("alignment"):
            continue
        obs = rows[rows.current_batch & rows.status.isin(["completed", "timeout"])].copy()
        obs["restricted_worker_seconds"] = obs.total_runtime.clip(upper=600)
        for (ds, algorithm), part in obs.groupby(["dataset", "algorithm"]):
            for feature in model_cols:
                if len(part) >= 10 and part[feature].nunique() >= 3 and part.restricted_worker_seconds.nunique() >= 3:
                    rho, _ = spearmanr(part[feature], part.restricted_worker_seconds)
                    controlled.append({"metric": metric, "dataset": ds, "algorithm": algorithm,
                                       "feature": feature, "n": len(part), "rho": rho})
        for scope, subset in [("pooled", obs)] + [("within_"+ds, part) for ds, part in obs.groupby("dataset")]:
            for feature in log_cols + model_cols:
                if scope != "pooled" and feature in log_cols:
                    continue
                valid = subset[[feature, "restricted_worker_seconds"]].dropna()
                if len(valid) < 10 or valid[feature].nunique() < 3 or valid.restricted_worker_seconds.nunique() < 3:
                    continue
                rho, _ = spearmanr(valid[feature], valid.restricted_worker_seconds)
                correlations.append({"metric": metric, "scope": scope, "feature": feature,
                                     "n": len(valid), "rho": rho})
        for feature in log_cols + model_cols:
            contrasts.append({"metric": metric, "feature": feature,
                              "success_median": obs.loc[obs.status.eq("completed"), feature].median(),
                              "timeout_median": obs.loc[obs.status.eq("timeout"), feature].median()})
        for ds, part in obs.groupby("dataset"):
            runtime_summary.append({"metric": metric, "dataset": ds, "current_batch_n": len(part),
                                    "timeout_rate": part.status.eq("timeout").mean(),
                                    "median_worker_observed": part.total_runtime.median(),
                                    "median_log_load": part.log_load_runtime.median(),
                                    "current_success_median_compute": part.loc[part.status.eq("completed"), "runtime"].median()})
    pd.DataFrame(runtime_summary).to_csv(OUT / "runtime_summary.csv", index=False)
    pd.DataFrame(correlations).to_csv(OUT / "runtime_spearman.csv", index=False)
    pd.DataFrame(controlled).to_csv(OUT / "runtime_spearman_same_dataset_algorithm.csv", index=False)
    pd.DataFrame(contrasts).to_csv(OUT / "timeout_feature_contrasts.csv", index=False)
    slow = long[long.status.eq("completed") & long.metric.str.startswith("alignment")].sort_values("runtime", ascending=False)
    slow.to_csv(OUT / "slowest_successful_alignment.csv", index=False)

    plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False})
    fig, axs = plt.subplots(2, 2, figsize=(13, 10), layout="constrained")
    colors = {ds: plt.get_cmap("tab10")(i) for i, ds in enumerate(df.dataset.unique())}
    for ds, part in full.groupby("dataset"):
        axs[0, 0].scatter(part.alignment_fitness, part.alignment_precision, label=ds, c=[colors[ds]], s=35, alpha=.7)
    axs[0, 0].set(xlabel="Alignment fitness", ylabel="Alignment precision", xlim=(-.03, 1.03), ylim=(-.03, 1.03),
                  title=f"All four successful: {len(full)} configurations")
    axs[0, 0].legend(fontsize=7, loc="lower right")
    bins = np.linspace(0, 1, 11)
    axs[0, 1].hist([full.alignment_fitness, full.alignment_precision], bins=bins,
                   label=["Alignment fitness", "Alignment precision"], color=["#2b8cbe", "#e18427"])
    axs[0, 1].set(xlabel="Score", ylabel="Configurations", title="Score distributions: complete cases")
    axs[0, 1].legend()
    byds = groups[groups.group.eq("dataset")].set_index("name")
    x = np.arange(len(byds))
    for offset, metric, color in [(-.2, "alignment_fitness", "#2b8cbe"), (.2, "alignment_precision", "#e18427")]:
        axs[1, 0].bar(x+offset, byds[metric+"_timeout"]/byds.models, width=.4, label=metric, color=color)
    axs[1, 0].set_xticks(x, byds.index, rotation=65, ha="right", fontsize=8)
    axs[1, 0].set(ylabel="Timeout fraction", title="Missing labels differ strongly by dataset", ylim=(0, 1.05))
    axs[1, 0].legend(fontsize=8)
    for ds, part in long[long.metric.eq("alignment_fitness") & long.current_batch].groupby("dataset"):
        ok = part[part.status.eq("completed")]
        timeout = part[part.status.eq("timeout")]
        axs[1, 1].scatter(ok.num_events, ok.total_runtime, c=[colors[ds]], s=22, alpha=.6)
        axs[1, 1].scatter(timeout.num_events, np.repeat(600, len(timeout)), c=[colors[ds]], marker="x", s=25, alpha=.4)
    axs[1, 1].set(xscale="log", yscale="log", xlabel="Log events", ylabel="Worker elapsed seconds",
                  title="Alignment fitness: crosses = censored at 600 s")
    fig.suptitle("Ten-minute evaluation: scores, coverage and timeouts", fontsize=16)
    fig.savefig(OUT / "alignment_overview.png", dpi=180)
    plt.close(fig)

    fig, axs = plt.subplots(1, 2, figsize=(13, 5), layout="constrained")
    for ds, part in full.groupby("dataset"):
        axs[0].scatter(part.alignment_fitness, part.alignment_precision, label=ds, c=[colors[ds]], s=35, alpha=.7)
    axs[0].set(xlabel="Alignment fitness", ylabel="Alignment precision", xlim=(-.03, 1.03), ylim=(-.03, 1.03),
               title="140 complete configurations / 119 structures")
    axs[1].hist([full.alignment_fitness, full.alignment_precision], bins=bins,
                label=["Fitness", "Precision"], color=["#2b8cbe", "#e18427"])
    axs[1].set(xlabel="Score", ylabel="Configurations", title="Scores span low to high, with high precision prevalent")
    axs[1].legend()
    fig.legend(*axs[0].get_legend_handles_labels(), loc="outside lower center", ncol=4, fontsize=8)
    fig.savefig(OUT / "alignment_scores.png", dpi=180)
    plt.close(fig)

    summary = {
        "models": len(df), "unique_structures": df.structural_group.nunique(),
        "all_four_success": len(full), "all_four_unique_structures": full.structural_group.nunique(),
        "all_four_unique_score_pairs_6dp": full[["alignment_fitness", "alignment_precision"]].round(6).drop_duplicates().shape[0],
        "alignment_pair_success": int(df.alignment_pair_completed.sum()),
        "alignment_high_both_0.9": int(((full.alignment_fitness >= .9) & (full.alignment_precision >= .9)).sum()),
        "alignment_low_both_0.5": int(((full.alignment_fitness < .5) & (full.alignment_precision < .5)).sum()),
        "alignment_fitness_low_precision_high": int(((full.alignment_fitness < .5) & (full.alignment_precision >= .9)).sum()),
        "alignment_fitness_high_precision_low": int(((full.alignment_fitness >= .9) & (full.alignment_precision < .5)).sum()),
        "full_pair_spearman": float(full[["alignment_fitness", "alignment_precision"]].corr(method="spearman").iloc[0, 1]),
        "input": str(SOURCE), "notes": [
            "Scores remain missing on timeout/error; never encoded as zero.",
            "Runtime associations use only current evaluation_id and capped worker elapsed time; censored times are not true completion times.",
            "Pooled correlations confound dataset and algorithm. Within-dataset summaries are descriptive, not causal.",
            "Structure grouping ignores markings. Exact hash join validates feature provenance.",
            "Alignment F1 is an added descriptive harmonic mean, not a separately measured metric."]}
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False))
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    print("\nGROUPS\n", groups.to_string(index=False))
    print("\nDISTRIBUTIONS\n", pd.DataFrame(distribution).to_string(index=False))
    print("\nRUNTIMES\n", pd.DataFrame(runtime_summary).head(4).to_string(index=False))


if __name__ == "__main__":
    main()
