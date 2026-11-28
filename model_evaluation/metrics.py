"""Explicit PM4Py definitions; all elapsed runtimes are measured by the worker."""

import math


class UnlimitedTokenReplay:
    @staticmethod
    def apply(log, net, initial, final, parameters=None):
        from pm4py.algo.conformance.tokenreplay.variants import token_replay
        # Token precision constructs its own replay parameters. Inject the limit
        # here, rather than assuming the outer precision parameters propagate.
        params = dict(parameters or {})
        params[token_replay.Parameters.THREAD_MAX_EX_TIME] = math.inf
        return token_replay.apply(log, net, initial, final, parameters=params)


def compute_metric(metric, log, net, initial, final):
    from pm4py.algo.conformance.alignments.petri_net import algorithm as alignments
    from pm4py.algo.conformance.tokenreplay import algorithm as replay
    from pm4py.algo.evaluation.replay_fitness.variants import alignment_based, token_replay
    from pm4py.algo.evaluation.precision import algorithm as precision

    parameters = {"show_progress_bar": False, "multiprocessing": False,
                  "max_align_time": math.inf, "max_align_time_trace": math.inf,
                  "thread_maximum_ex_time": math.inf}
    if metric == "alignment_fitness":
        aligned = alignments.apply_log(log, net, initial, final,
            variant=alignments.Variants.VERSION_STATE_EQUATION_A_STAR, parameters=parameters)
        if len(aligned) != len(log) or any(item is None for item in aligned):
            raise ValueError("Incomplete alignments; refusing a partial-log fitness label")
        details = alignment_based.evaluate(aligned)
        value = details["log_fitness"]
    elif metric == "token_fitness":
        parameters.update(consider_remaining_in_fitness=True,
                          consider_activities_not_in_model_in_fitness=True)
        aligned = replay.apply(log, net, initial, final,
            variant=UnlimitedTokenReplay, parameters=parameters)
        if len(aligned) != len(log) or any(item is None for item in aligned):
            raise ValueError("Incomplete token replay; refusing a partial-log fitness label")
        details = token_replay.evaluate(aligned)
        value = details["log_fitness"]
    elif metric in ("alignment_precision", "token_precision"):
        if metric == "token_precision":
            parameters["token_replay_variant"] = UnlimitedTokenReplay
        variant = (precision.Variants.ALIGN_ETCONFORMANCE if metric == "alignment_precision"
                   else precision.Variants.ETCONFORMANCE_TOKEN)
        value = precision.apply(log, net, initial, final, variant=variant, parameters=parameters)
        details = {}
    else:
        raise ValueError(f"Unknown metric: {metric}")
    value = float(value)
    if not math.isfinite(value) or not 0 <= value <= 1:
        raise ValueError(f"Invalid metric value: {value}")
    return value, {key: float(value) for key, value in details.items()}
