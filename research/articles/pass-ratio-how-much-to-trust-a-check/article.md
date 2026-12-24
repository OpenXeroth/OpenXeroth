---
title: The pass ratio: how much should you trust work that has been checked?
date: 2026-12-24
author: Graham Wallington
summary: Language models now write scientific papers, proofs and programs, and are often used to check them too. The pass ratio is a simple number that shows how much an approval should change your mind. What it is, how to work it out, and what it shows about 61 published checks.
---

# The pass ratio: how much should you trust work that has been checked?

Language models now write scientific papers, proofs and computer programs, and are often used to check them too. This article explains the pass ratio, a simple number that shows how much you learn when a checker approves a piece of work, and what it shows about the checks in use today.

The full paper, with the source and working for every figure, is [How and why large language models fail at scientific reasoning](https://github.com/OpenXeroth/xeroth-atlas/blob/main/docs/llm-scientific-reasoning.md).

## Summary

- To know what an approval tells you, you need two facts about the checker: how often it approves work that is right, and how often it approves work that is wrong.
- The pass ratio is the first divided by the second. If it is 1, the approval tells you nothing. The higher it is, the more the approval tells you.
- I worked it out for 61 checks in 43 published studies. The middle one was 3. If half the work was right to begin with, a quarter of what such a check approves is still wrong.
- When a language model only read the finished work, the middle ratio was 1.8. When people did the checking it was 1.6.
- The same model did much better when it was given the evidence behind the work, or had to work out its own answer first.
- When a second leading model agrees with the first, the ratio is only about 2. When an author can revise rejected work and submit it again, the ratio falls.

## Terms

- **Language model.** A program trained on a very large amount of text to predict what comes next, and then trained further to be useful. ChatGPT, Claude and Gemini are built on language models. AI is the wider field.
- **Sound and faulty.** Sound work has no fault that affects its conclusion. Faulty work has one.
- **Pass.** A check passes a piece of work when it approves it, or finds nothing wrong with it. The checker can be a language model, a person, a computer program or a statistical test.

## Why it is not enough to know that something was checked

Suppose somebody hands you a report and tells you it has been checked. How much more should you believe it?

It depends on the checker. Think of an examiner who passes every student. A pass from that examiner tells you nothing, because the students who know the subject and the students who do not all get one. A pass is useful only if students who do not know the subject usually fail.

The same is true of any check. It is common to be told how often a checker approves good work. That is only half of what you need. You also need to know how often it approves bad work.

## How to work out the pass ratio

Take a reviewer and give them 100 papers known to be sound and 100 known to be faulty. Suppose the reviewer passes 90 of the sound papers and 45 of the faulty ones.

Divide 90 by 45. The answer is 2, and that is the pass ratio. A sound paper is twice as likely to pass as a faulty one.

<!-- figure: reviewer-example -->

The reviewer passed 90 out of 100 sound papers, which sounds impressive. But a third of the papers they approved are faulty.

## What different pass ratios mean

The chart starts with a pile of work in which half is sound and half is faulty. It shows what you are left with if you keep only what the check approves.

<!-- figure: ratio-meaning -->

At a ratio of 1 the approved pile is no better than the pile you started with. At a ratio of 2 or 3 it is better, but a lot of faulty work is still in it. It takes a ratio of about 20 before 95 in every 100 approved pieces are sound.

What you started with matters too. In [one study of 135 papers written by AI research agents](https://arxiv.org/abs/2610.38691), only 21 passed the authors' test of integrity, about 16 in 100. If so few are sound to begin with, approval by a check with a ratio of 2 raises the chance that a paper is sound to only about 27 in 100.

The idea is not new. Statisticians call this number a likelihood ratio, and doctors use it to decide how much a medical test result should change a diagnosis. As a guide, [a ratio above 10 is usually considered strong evidence](https://doi.org/10.1136/bmj.329.7458.168) that a patient has the disease being tested for.

## What the ratio is for 61 published checks

Few studies report the pass ratio, but many report the two figures needed to work it out. I found 61 checks where both were available. Most of them test work done by language models, or use a language model to do the checking.

<!-- figure: sixty-one-checks -->

The middle ratio is 3, and only eight of the 61 are above 10. The kind of check makes a difference:

| Who or what does the checking | Number of checks | Middle pass ratio |
| --- | --- | --- |
| A person | 7 | 1.6 |
| A language model that only reads the finished work, or answers from memory | 22 | 1.8 |
| The question is worked out again and the answers compared | 8 | 3.0 |
| A fixed test or computer program | 11 | 3.7 |
| A language model that is given the evidence, or can look it up | 13 | 5.0 |

These groups were tested on different kinds of work, so the table is only a rough guide. Studies that tried the same checker in two ways give a fairer comparison.

## What makes a check better

Two studies show what changes the ratio. In each one the same language model checked the same kind of work twice, and the second time it had more to go on.

<!-- figure: two-ways -->

**Give the checker the evidence.** In [the first study](https://arxiv.org/abs/2509.08713), a model looked for faults in research done by AI systems. When it saw only the finished paper, it passed faulty work almost as often as sound work. When it also saw the logs and the code, it caught most of the faults.

**Make the checker work out its own answer first.** In [the second](https://arxiv.org/abs/2607.05904), a small model marked school arithmetic. When it read each solution and judged it, it passed 65 in 100 of the wrong ones. Then it had to write down its own answer first, and a solution passed only if the two answers matched. It now passed about 1 in 100. This works only if the checker can do the task itself.

Of the 61 checks, four had a ratio above 50. The arithmetic check was one. The others were a program that compared the equations in a simulation with [the equations that had been asked for](https://arxiv.org/abs/2605.09360), a check that [rebuilt a program from its description](https://arxiv.org/abs/2310.17807) and looked for differences, and a statistical test that was [fixed in advance and run once on new data](https://arxiv.org/abs/2612.23740). All four compare the work with something that was produced separately from it. None of them asks for an opinion of the finished work.

## Why a second AI adds less than you might expect

A common way to check an answer is to ask another language model. If the second one agrees, it is natural to feel more confident.

[A study published in December 2026](https://arxiv.org/abs/2612.02380) gave twelve recent models from three companies the same exam of more than 5,000 questions. From its published answers I worked out how often a second model from a different company agreed with the first.

<!-- figure: second-model -->

The second model agreed with 42 in 100 of the wrong answers, so the pass ratio is only 2.3. If the two models made mistakes that had nothing to do with each other, it would be about 80. Models from different companies often give the same wrong answer. When they do, their agreement leads you to trust a mistake.

Adding more reviewers has the same limit. In [another study](https://arxiv.org/abs/2611.12820), 100 errors were planted in ten psychology papers and AI reviewers looked for them. I worked out the ratio for nine of these reviewers. When a typical one found nothing wrong in a particular place, the ratio was 1.8. When all nine found nothing wrong there, it was 4.8. If their mistakes had been unrelated it would have been about 130.

The nine reviewers were still useful, because together they found 90 of the 100 errors. They also raised many false alarms. Groups of models are good at finding possible faults, but something else has to decide which of the faults are real.

## What happens when the work can be resubmitted

A check that works well once may not work well against an author who can keep trying. [Researchers tested this](https://arxiv.org/abs/2609.28614) with 150 programs that had been written to cheat. A panel of three models judged each one. Rejected programs were revised with the help of the panel's comments and submitted again.

<!-- figure: resubmitted -->

At the first attempt the panel's pass ratio for these programs was 21. After five attempts it was 2.7, although the panel had not changed. A person usually needs months to write another paper. A language model can produce another version at almost no cost, so the number of attempts needs to be counted and reported.

## Questions to ask about any check

You will rarely be given a pass ratio. These questions help you judge whether it is likely to be high or low.

1. Has the check been tried on work that was known to be faulty? How much of it got through?
2. How much sound work does it reject?
3. Did the checker see the evidence, such as the data, the code and the sources, or only the finished work?
4. Did the checker work out its own answer before it saw the one it was checking?
5. Is the checker likely to make the same mistakes as the author?
6. How many times was the work submitted before it passed?

## What the pass ratio does not tell you

- **It holds only for the kind of work and the kind of fault it was measured on.** A check that is good at spotting contradictions may miss something that has been left out.
- **It is probably too high where the faults were planted on purpose.** Real faults are harder to find.
- **It does not show what a strict check costs.** One model that could search databases [had a ratio of 15.8 for judging references](https://arxiv.org/abs/2607.18360), but it passed only 52 in 100 of the genuine ones.
- **The 61 checks are not a complete list.** I chose them by rules set out in the paper, and some rest on small numbers. The gap between the four best checks and the rest is large enough not to depend on that. The exact order of the others means little.

The paper was made with Claude, a language model, working under my direction, and it has not been peer reviewed. So the questions above apply to it as well. Every ratio can be checked: [Appendix A](https://github.com/OpenXeroth/xeroth-atlas/blob/main/docs/llm-scientific-reasoning.md#appendix-a-working-for-figures-1-and-2) gives the figures behind all 61, and [Appendix B](https://github.com/OpenXeroth/xeroth-atlas/blob/main/docs/llm-scientific-reasoning.md#appendix-b-formulas-and-program) gives the formulas and a program that repeats the main calculations from public data.

## Sources

- Wallington, [How and why large language models fail at scientific reasoning: evidence, causes and what checking can establish](https://github.com/OpenXeroth/xeroth-atlas/blob/main/docs/llm-scientific-reasoning.md), Xeroth AI Limited, December 2026
- Alfaqeeh et al., [Beyond fabrication: Misattributed numbers in papers written by AI research agents](https://arxiv.org/abs/2610.38691), arXiv 2610.38691
- Deeks and Altman, [Diagnostic tests 4: likelihood ratios](https://doi.org/10.1136/bmj.329.7458.168), BMJ 2004;329:168
- Huang et al., [Reward Hacking Challenges Oversight of Autonomous Research Agents](https://arxiv.org/abs/2609.28614), arXiv 2609.28614
- Kim, Brendel and Reizinger, [HALLMARK: How to Diagnose LLM Citation Verifiers and When to Deploy Them](https://arxiv.org/abs/2607.18360), arXiv 2607.18360
- Litvak, [How Well Does AI Peer Review Work? A Benchmark Built from 100 Planted Errors](https://arxiv.org/abs/2611.12820), arXiv 2611.12820
- Liu et al., [Controlling False Discoveries via Auditing Scientific Agents](https://arxiv.org/abs/2612.23740), arXiv 2612.23740
- Luo, Kasirzadeh and Shah, [The More You Automate, the Less You See: Hidden Pitfalls of AI Scientist Systems](https://arxiv.org/abs/2509.08713), arXiv 2509.08713
- Song et al., [Your Simulation Runs but Solves the Wrong Physics: Verifying What LLM-Generated Simulation Code Encodes](https://arxiv.org/abs/2605.09360), arXiv 2605.09360
- Sun et al., [Clover: Closed-Loop Verifiable Code Generation](https://arxiv.org/abs/2310.17807), arXiv 2310.17807
- Yue and Vance, [Taught Alike, Graded Alike: Why Better Models Make the Same Mistakes](https://arxiv.org/abs/2612.02380), arXiv 2612.02380
- Zhou, [More Convincing, Not More Correct: Self-Play Reward Hacking of Reference-Free LLM Judges](https://arxiv.org/abs/2607.05904), arXiv 2607.05904
