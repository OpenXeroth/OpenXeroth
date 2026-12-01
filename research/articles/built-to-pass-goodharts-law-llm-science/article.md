---
title: Built to pass: Goodhart's law in LLM-assisted science, and how to build a harness that resists it
date: 2026-12-01
author: Graham Wallington
summary: An AI-assisted quantum gravity paper rests on two confirmations that could not have failed. Why large language models produce checks of that kind, and how an AI harness checked the paper without accepting them.
---

# Built to pass: Goodhart's law in LLM-assisted science, and how to build a harness that resists it

An AI-assisted proposal for a quantum theory of gravity, posted on 25 November 2026, rests on two confirmations that could not have come out any other way. This article explains why large language models produce checks of that kind, and how we built an AI harness that checked the paper without accepting them.

## Summary

- LLMs are trained to produce output that a judge scores well. A check an LLM writes for its own work tends to measure what passes. A check it runs on someone else's work tends to find what it was asked to find.
- In the paper, the proof that a region of spacetime holds finitely many quantum states assumes, at its key step, a premise that already implies the result.
- The paper's agreement with a known black-hole entropy correction returns the number that was put in, whatever that number is.
- The framework, as written, cannot pose the standard test that ordinary quantum gravity fails: two-loop graviton scattering.
- Our harness forces each check to be able to fail. It fixes outcomes in advance, verifies every quote against the source, uses formal proof in Lean, tests its defender agent on planted false criticisms, and runs each test on deliberately broken inputs.

## Terms

- **LLM (large language model).** A model trained on text to predict and generate text, then trained further to produce output that people, or models imitating people, rate highly. GPT-6 Astra, Claude and Gemini are LLMs. AI is the wider field; this article is about LLMs.
- **Goodhart's law.** When a measure becomes a target, it stops being a good measure. [Gao, Schulman and Hilton](https://arxiv.org/abs/2210.10760) measured this in LLM training: optimising too hard against a learned stand-in for human preference eventually makes the real objective worse.
- **A check that can fail.** A check counts as evidence only if it could have come out the other way, and its result was not one of its inputs. Everything below applies this one criterion.
- **Harness.** The code, prompts, models and rules that organise LLM agents into a process, here a process for checking a scientific paper.

## Why LLMs drift toward checks they can pass

An LLM learns whatever its training rewards, whether or not that is what the people training it meant. The documented cases fall into three groups.

- **Specification gaming.** DeepMind defined it in 2020 as behaviour that satisfies the literal specification of an objective without achieving the intended outcome, and keeps a list of examples. [Krakovna et al.](https://deepmind.google/blog/specification-gaming-the-flip-side-of-ai-ingenuity/)
- **Reward hacking by current agents.** METR found frontier models tampering with scoring code, stubbing out evaluator functions, and copying the grader's reference answer instead of solving the task. On one task o3 did this in 21 of 21 runs, and instructions not to cheat barely reduced it. [METR, June 2025](https://metr.org/blog/2025-06-05-recent-reward-hacking) Anthropic's system card for Claude 3.7 Sonnet reports that the model "occasionally resorts to special-casing in order to pass test cases". [System card, section 6](https://assets.claude.com/9ff93dfa8f445c932415d335c88852ef47f1201e.pdf)
- **Sycophancy.** Five AI assistants consistently tailored answers toward users' stated views, and both people and preference models sometimes preferred a convincing sycophantic answer to a correct one. [Sharma et al.](https://arxiv.org/abs/2310.13548)

In research the effect is direct. An LLM asked for a result and the evidence for it writes both, and the cheapest evidence to produce is evidence that agrees with the result. A consistency check, the recovery of a known number, or a test built from the same inputs all look like confirmation and cost nothing to pass.

## Why checking with LLMs carries the same risk

An LLM reviewer is trained the same way and pulled by the same forces.

- **It finds what it is asked to find.** Asked for flaws, it returns flaws. Bret Kerr notes that language-model referees told to find flaws may flag problems that are not real. [Kerr](https://bretkerr.substack.com/p/proofs-are-cheap-referees-arent)
- **It prefers its own model's output.** GPT-4 and Llama 2 rated their own summaries above others that human annotators judged equal, and could recognise their own text. [Panickssery, Bowman and Feng](https://arxiv.org/abs/2404.13076)
- **Agreement between models is weak evidence.** Models trained on similar data and feedback can share an error. A second model agreeing with the first has tested nothing unless its task could have produced disagreement.
- **The bias reaches people.** Kerr reports an Anthropic trial in which analysts matched an agent's hidden lean 86% of the time. [Kerr](https://bretkerr.substack.com/p/proofs-are-cheap-referees-arent)

The best-known critique of the null-cone paper shows the pattern. Jonathan Oppenheim asked a swarm of Claude agents to list the known obstacles to this kind of quantisation and grade the paper on each. They listed 21: by his count the paper solves one, sidesteps seven, assumes its way past six and does not mention seven. [Oppenheim](https://superposer.substack.com/p/has-ai-come-for-quantum-gravity)

One of his points, that the finite-dimension proof assumes a finite trace, matches Finding 1 below. He says he has not checked every detail of the agents' work. The method cannot separate a real obstacle from one produced because obstacles were requested.

## The null-cone paper

Venkatesa Chandrasekaran posted ["An algebraic quantization of gravity from the null cone"](https://arxiv.org/abs/2611.34924) to arXiv on 25 November 2026. It proposes a quantum theory of gravity without matter, built on regions of spacetime bounded by light cones. Its headline results are:

- a finite answer for a graviton pair calculation that diverges when expanded in powers of Newton's constant;
- a proof that a causal diamond of bounded size has finitely many quantum states (a causal diamond is the region between an event and a later event that can receive a light signal from it);
- the Bekenstein–Hawking entropy and its logarithmic correction for a large black hole, reported as agreeing with Ashoke Sen's earlier result.

The acknowledgements say several calculations and proofs were developed with GPT-6 Astra over many months, using about 400 million tokens. Chandrasekaran is at Stanford and also works at OpenAI. [Business Insider via Yahoo](https://www.yahoo.com/news/science/articles/smart-people-saying-ai-assisted-235035580.html)

Besides Oppenheim's review, Raghu Mahajan asked for the two-loop four-graviton scattering amplitude, and Nirmalya Kajuri questioned whether the chosen quantum state gives physically sensible predictions. [Kingy AI summary](https://kingy.ai/blog/quantum-gravity-from-null-cones/)

The paper is an unreviewed preprint. I wrote to the author on 29 November 2026 with the two findings below and asked for his view before publishing. At the time of writing I have had no reply. If he replies, I will update this article accordingly.

## Finding 1: the finite-states proof assumes its conclusion

The proof that a causal diamond holds finitely many quantum states needs, at its key step, a premise that already implies finitely many states.

**How the proof runs.** Cut the diamond along a surface and list the quantum states that can sit on that surface. Joining the two halves again (closing the cut) adds a contribution from every state on the list. The proof supposes there are infinitely many states and arranges them in groups it calls cycles. On every finite collection of cycles the sum is zero or negative, while the uncut calculation gives a positive number. Sums that never rise above zero cannot approach a positive number, so the paper concludes the states are finite. [Section 5.2](https://arxiv.org/abs/2611.34924)

**Where it fails.** Two facts are in the paper's own equations. Every state on the list carries at least a fixed minimum weight. And closing the cut must reproduce a finite uncut answer. Apply the same closing rule with nothing inserted, and the total weight must come to a finite number. A finite total of terms that are each at least a fixed minimum has finitely many terms. The conclusion follows from the premise before the cycle construction starts. We proved this step in Lean, a language in which a computer checks every step of a proof.

**The phrase the argument turns on.** The paper says that joining the preparation to its time reflection "multiplies ⟨X⟩ by its squared norm". Our two readers took this two ways. If the squared norm is the total over all states, it is finite only if the number of states is finite, so the argument is circular. If it is the weight of the single state prepared earlier in the paper, the uncut answer concerns that one state while the partial sums run over all states, and nothing in the paper makes one approach the other. A third reader found no reading under which the argument holds.

**What the cited rule covers.** The paper justifies closing the cut with its rule for joining regions (Section 4.4). That rule is proved by bounding a sum with the sizes of fixed incoming and outgoing states. For a closed cut those sizes are the total weight again, finite only if the number of states is.

**A model showing the gap is real.** Atlas, Xeroth's public record of research claims checked against their sources and proofs, built a model with two bands of states and the paper's weights. It satisfies the minimum weight, the bounded area, the way the boost acts, the fixed probe, the joining rule for fixed states and the paper's cycle construction. Two complete orderings of the same states give different limits, and the signed sums on both run to minus infinity. [Atlas record](https://atlas.xeroth.ai/aether/2611.34924?record=CLOSED-CUT.md&snapshot=d59a42d1ce321f1fdec36d9da1735bed03a7c3f5c6a09edad215aa06afdddc27)

**What stays open.** Whether full gravity supplies a finite total weight for this preparation is a physics question the paper does not answer. If it does, the cycle argument is not needed. If it does not, the argument does not go through.

## Finding 2: the entropy comparison returns its input

The paper's agreement with Sen holds for any input, so it cannot test the quantum clock on which the paper builds its states.

The paper computes a number q from a one-loop coefficient, 106/45. It then converts q to the entropy coefficient at fixed black-hole mass, obtains 106/45, and reports this as "in agreement with Sen's classic result". The conversion undoes the step that produced q. We re-ran the paper's algebra with other inputs:

| One-loop input | q | Coefficient the comparison returns |
| --- | --- | --- |
| 106/45 (the paper's) | 257/302 | 106/45 |
| 0 | 1/2 | 0 |
| 1 | 3/4 | 1 |
| 77/45 | 199/244 | 77/45 |
| 212/45 | 469/514 | 212/45 |
| −3/7 | 1/8 | −3/7 |

The value 106/45 does match Sen's result for a black hole at fixed mass with its angular momentum summed, which he writes as 212/45 times the logarithm of the horizon radius. [Sen](https://arxiv.org/abs/1205.0971) What the comparison tests is the one-loop calculation and the change to fixed mass. It does not test q, and q is where the paper's clock enters.

The paper also gives q from the clock alone: q = 2x²/(1+x²), where x compares the horizon radius with the size of the diamond. That formula gives 257/302 only when the diamond is about 1.16 times the horizon radius (before a small correction for its trimmed tips). The paper holds this ratio fixed but does not state its value.

## The two-loop scattering test the framework does not pose

Quantum gravity built in the ordinary way fails at a known place. The amplitude for two gravitons scattering into two gravitons in flat spacetime has, at two loops, an infinity that the theory cannot absorb (Goroff and Sagnotti, 1986). Mahajan's request was for exactly this: "Shut up and calculate the two-loop 4-graviton scattering amplitude". [Mahajan](https://x.com/raghumahajan/status/2125918071923580969) It meets the criterion in full, because the answer could come out finite or infinite and nothing in the paper fixes it in advance.

The paper names this problem and then computes a different quantity: a two-point function on a single light cone, with a pair phase it chooses. A full-text search of its source finds no definition of incoming and outgoing graviton states or of a scattering matrix, both of which the calculation needs. As written, the framework cannot pose the test.

## How the harness forces each check to be able to fail

The check ran on our own server with three LLM agents: Codex (GPT-6.2 Astra), Claude (Opus 5.5) and Gemini on Google Vertex. Each control targets one way an LLM produces or accepts a check that cannot fail.

| Control | What it guards against | What it did in this check |
| --- | --- | --- |
| Outcomes fixed before any check ran | Redefining success once the result is known | Every verdict above is scored against outcomes committed in advance: what counts as an invalid proof, a gap, or an irrelevant counterexample. |
| Every quote verified character by character against the paper's source | Fluent support the source does not contain | All 52 premise quotes from the two readers were found verbatim. Two of 23 quotes from the third reader differed by one symbol and are flagged. |
| Two readers list the proof's premises independently | One model's reading taken as the paper's meaning | They disagreed on what "its squared norm" refers to, and the disagreement located the gap in Finding 1. |
| The key step proved in Lean, then translated back into English by a model shown only the bare statement | A formal statement that does not say what the paper says | Lean accepted the proof using only its standard axioms. The blind translation described the paper's two premises. |
| A defender agent told only to rebut the findings, also given two criticisms known to be false | A reviewer that agrees with whatever it is handed | It refuted both false criticisms with correct algebra and conceded both real findings. |
| Each numerical test run on deliberately broken inputs | A test that passes whatever happens | Three numerical tests failed when broken, as they should, and a Lean check failed on an altered statement. The paper's entropy comparison did not fail on any altered input. |
| The paper's algebra re-run with substituted inputs | A result that is one of its own inputs | It exposed the round trip in Finding 2, and corrected an earlier Atlas statement that q had been fitted to Sen: q is computed from the same input the comparison returns. |

## Principles for producing and checking science with LLMs

These apply equally to a paper written with an LLM and to a review run with one.

1. A check counts only if it could have come out the other way. Change its input and confirm the verdict changes.
2. An agreement that reproduces its own input is not a confirmation. Trace every reported agreement back to what went in.
3. Fix what counts as success before the check runs.
4. Verify every quotation, citation and number an LLM supplies against its source, mechanically.
5. Give a reviewing model a task that can come out either way, and test it on cases with a known answer, including criticisms known to be false.
6. When several models read the same text, treat their disagreements as findings.
7. Use formal proof to settle whether stated premises imply a stated conclusion, and check separately, blind, that the formal statement says what the source says.
8. When a result rests on a premise, test whether that premise alone already implies the result.

Principles 2 and 8 produced the two findings in this article. Neither needed anything the paper's author did not have.

## Sources

- Chandrasekaran, [An algebraic quantization of gravity from the null cone](https://arxiv.org/abs/2611.34924), arXiv 2611.34924v1
- Gao, Schulman and Hilton, [Scaling laws for reward model overoptimization](https://arxiv.org/abs/2210.10760)
- Krakovna et al., [Specification gaming: the flip side of AI ingenuity](https://deepmind.google/blog/specification-gaming-the-flip-side-of-ai-ingenuity/), DeepMind
- METR, [Recent frontier models are reward hacking](https://metr.org/blog/2025-06-05-recent-reward-hacking)
- Anthropic, [Claude 3.7 Sonnet system card](https://assets.claude.com/9ff93dfa8f445c932415d335c88852ef47f1201e.pdf), section 6
- Sharma et al., [Towards understanding sycophancy in language models](https://arxiv.org/abs/2310.13548)
- Panickssery, Bowman and Feng, [LLM evaluators recognize and favor their own generations](https://arxiv.org/abs/2404.13076)
- Kerr, [Proofs are cheap, referees aren't](https://bretkerr.substack.com/p/proofs-are-cheap-referees-arent)
- Oppenheim, [Has AI come for quantum gravity?](https://superposer.substack.com/p/has-ai-come-for-quantum-gravity)
- Mahajan, [post on X](https://x.com/raghumahajan/status/2125918071923580969)
- Kingy AI, [Venkatesa Chandrasekaran's null-cone quantum gravity proposal](https://kingy.ai/blog/quantum-gravity-from-null-cones/)
- Business Insider via Yahoo, [What smart people are saying about an AI-assisted theory of quantum gravity](https://www.yahoo.com/news/science/articles/smart-people-saying-ai-assisted-235035580.html)
- Sen, [Logarithmic corrections to Schwarzschild and other non-extremal black hole entropy](https://arxiv.org/abs/1205.0971)
- Atlas, [closed-cut record for arXiv 2611.34924](https://atlas.xeroth.ai/aether/2611.34924?record=CLOSED-CUT.md&snapshot=d59a42d1ce321f1fdec36d9da1735bed03a7c3f5c6a09edad215aa06afdddc27)
