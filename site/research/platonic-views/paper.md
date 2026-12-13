# Good views, scale and a measured gap: how far separately trained radar and camera models agree

13 December 2026

Graham Wallington and Jackie Lighten, Xeroth AI Limited

## Abstract

A recent theorem says that two models trained separately, each on good views of its own kind of data, should reach the same description of the world up to a rotation; that is, differing only in how their internal coordinates are oriented. A second says there is a ceiling on how well they can agree, set by how much each kind of data can tell about the other. We test the first, and put a measured floor under the second, on two satellite sensors that see the same places: the Sentinel-1 radar and the Sentinel-2 camera. ResNet-50 models are trained from scratch with no radar and camera pair ever shown together, and scored on 10,362 test places in regions no model was trained on.

Trained on good views (two dates of a place, each altered), separately trained radar and camera models find the same place in the first ten of 3,454 in 26.4% of cases (95% interval 21.9 to 30.1), against 3.3% on bad views (two altered copies of one picture). In the quantity the second theorem bounds, the mean canonical correlation between the two embeddings, they reach 0.31. A network that is shown matched pairs and trained to reproduce one sensor model's embedding from the other sensor's pictures reaches 0.52 against the same target models, and 48.6 to 52.2% retrieval. Because the theorem's ceiling is at least what any such network reaches, separate training falls at least 0.21 short of it. The same gap appears against three independently trained target models of each sensor. With all 144,178 places the two figures are 0.37 and 0.63, so more places do not close the gap.

The matched-pair network is a floor, not the ceiling. From a model's own pictures, where everything is available, the same kind of network reaches 0.92 to 0.95 and not 1, and its scores are still rising with more places. More places raise separate agreement with shrinking gains (6.8%, 17.0%, 26.4%, 30.2% and 32.4% from 3,973 to 144,178 places), and only together with longer training: at equal training steps the largest set is not ahead (0.8 points, interval -1.0 to 2.6), and three times the training on a fixed set lowers agreement by 2.9 points. In a small listed radar world where every answer can be computed exactly, networks trained with a whitened objective reach the exact best agreement and networks trained with LeJEPA approach it only with long training; on the satellites the two objectives do not differ (0.5 points, interval -1.1 to 2.5). Separate training on good views leaves a measurable part of the agreement between two sensors unused. Whether better views can recover it without matched pairs is open.

## 1. Introduction

The Platonic Representation Hypothesis (Huh and others, 2024) holds that models trained on different kinds of data come to describe the world in the same way. Two recent theorems by Balestriero and LeCun make the idea precise for joint-embedding training, in which a model learns to give two views of the same thing the same embedding (the list of numbers the model outputs for an input).

The first (October 2026) says that two models trained separately, on different kinds of data, reach the same embedding up to a rotation when each is trained on good views: two independent observations of the same scene, rather than two altered copies of one observation. The authors test it on text and images and state that their image models were mostly not trained on good views.

The second (November 2026) says that how well one model can ever be lined up with another is capped by how much of the second model's embedding the first kind of data can predict. The ceiling is proved to exist. It is not measured for any pair of physical sensors.

Both are statements about what should happen. This paper tests the first and puts a measured floor under the second on two real sensors that look at the same places: the Sentinel-1 radar and the Sentinel-2 camera. Satellite archives give good views for free, because each place is pictured on several dates. We ask four questions.

1. Do good views bring separately trained radar and camera models together, and how far?
2. How far could they come: what is the least the two sensors allow, and how far short of it does separate training fall?
3. Do more places and more training close the gap between the two?
4. In a world small enough to compute the right answers exactly, do networks trained as ours are reach them?

No radar and camera pair is ever shown to a model during training. Agreement is scored by the retrieval measure the theorems' authors use in their experiments, and by the quantity their second theorem bounds.

## 2. Related work

**The theorems.** Balestriero and LeCun (October 2026) prove that joint-embedding models trained separately on good views of two kinds of data agree up to a rotation, give a lower bound on the remaining disagreement, and report in their own Table 6 that measured disagreement is well above the bound. Their November 2026 paper proves that agreement is capped by the part of one model's embedding the other kind of data can predict. Liang and others (2023) and Shihata (2026) argue the same cap in other forms.

**When the solution is not unique.** Li (2026) shows that when both views are the same state, the training objective has many equally good solutions. Xu (2026) gives worked cases in which good views do not lead to a solution unique up to a rotation under Gaussian-regularised joint-embedding objectives such as LeJEPA. Training on pairs recovers what the pairs share only up to a smooth remapping (Yao and others, 2024; Daunhawer and others, 2023), and which features a network finds depends on its design (Saunshi and others, 2022; Cabannes and others, 2023). Johnson, El Hanchi and Maddison (2022) show networks recovering exactly computed solutions on constructed tasks.

**Measured agreement.** DuoJEPA (Gokmen, 2026) trains radar and camera models on the same dataset as this paper. Trained together they reach 83-84% top-10 retrieval among 4,000 places; trained separately on altered copies, as a control, 7-11%. Chen and Bonner (2025), Mahner and others (2026) and Radwan (2026) find that what models share carries the meaning and that a small core is common to many models. Koepke and others (2026) find that convergence with model size is weak in existing models. Tjandrasuwita and others (2025) find that agreement falls as each kind of data holds more that the other lacks, on made-up data and rewritten captions. Duraphe and others (2026) find models of different astronomical instruments share geometry without sharing physical meaning.

**What is new here.** None of these papers trains two sensor models from scratch on good views, without paired training, and scores them by the published measure; none puts a measured floor under the cap for two physical sensors; none asks whether more places move separately trained sensor models toward it. We do all three, and check our methods in a world where the answers are known exactly.

## 3. Methods

### 3.1 Data

SSL4EO-S12 version 1.1 (Blumenstiel and others, 2025) pairs Sentinel-1 radar pictures (two channels, VV and VH, in decibels) with Sentinel-2 camera pictures (Level-2A, 12 bands) of the same places, on four dates about three months apart. Its training part holds 243,968 places in 477 files. We used all of them, at the dataset's revision 97a91733.

Places were assigned to training, tuning and test regions by 5-degree blocks of latitude and longitude, with a 25 km buffer between regions of different kinds; places in a buffer were dropped, leaving 237,560. A training place is one in a training region whose four dates are all usable: no missing pixels, and the radar picture within 15 days of the camera picture. There are 144,178 such places. The models read the central 128 by 128 pixels (1.28 km) of each 264 by 264 picture.

### 3.2 Test places

All tuning and test places lie in tuning and test regions, so they are at least 25 km from every training place, and they come from the 359 files that hold none of the held places described below. Each place is scored on its two usable dates that lie furthest apart. 4,040 tuning places fit the whitening of each model and, for the first 1,000 of them, the rotation between two models. The test places form three separate pools of 3,454 (10,362 in all). Every figure is the mean over the three pools; the pools agree with each other within 0.4 points.

### 3.3 Models and training

Every model is a ResNet-50 with a projector giving 128 numbers, trained from scratch with 256 places a step. A model sees one sensor only. Two training objectives are used:

- **LeJEPA** (Balestriero and LeCun, 2025): pulls the two views' embeddings together and pushes the spread of embeddings toward a standard Gaussian, with weight 0.05 on the spreading term. This is the main objective, used unless stated.
- **The whitened objective**: the two views are centred together, S is their pooled spread and C their cross-spread, and the loss is 128 minus the trace of S⁻¹C. It is 0 when the views agree exactly after whitening, and shrinking the outputs cannot lower it. Its best solution is the one the theorems describe.

The two views of a place given to a model are one of four kinds:

- **same**: one picture, twice;
- **standard** (bad views): one picture, altered twice by zoom to 75-100%, flips, a shift of the zoomed window, and brightness and contrast;
- **dates**: two dates of the place, without alteration;
- **dates with standard alteration** (good views): two dates, each altered as above.

Radar and camera models of one run see the same places, dates and alterations in the same order. Each kind is trained three times (runs 1 to 3) per sensor, except the two largest numbers of places below, trained twice.

The main models are trained for 19,531 steps on 35,755 training places drawn from 118 of the files, which we call the held places. Further models change one thing at a time from the good-views model:

- **one alteration only**: two dates with zoom only, flip only, or shift only;
- **fewer outputs**: 16 or 32 instead of 128;
- **more or fewer places**: 3,973 and 11,918 places (subsets of the held places), 71,661 places and all 144,178 places (each set contains the smaller ones), with steps scaled to the number of places (39,144 steps at 71,661 places, 78,757 at 144,178) so that every size sees each place about 140 times;
- **longer training**: three times the steps (58,593) on the held places;
- **half the pairs from two dates**: each pair is two dates with probability one half, and otherwise one date twice, both altered.

Every 1,953 steps a copy of each model is kept, so agreement can be followed through training.

A camera model with a different design, a ViT-S/16 transformer trained with the whitened objective on good views, is used to ask whether the directions shared with radar are also shared with another camera network.

### 3.4 The measures of agreement

**Retrieval after a rotation.** This is the measure Balestriero and LeCun (2026) and DuoJEPA (Gokmen, 2026) report. Each model's embeddings are whitened on its tuning pictures. One rotation is fitted between the two models on 1,000 tuning places (orthogonal Procrustes). Then each test picture from model a is asked to find the same place's picture from model b among the 3,454 places of its pool, by cosine similarity. The score is the share of places whose right partner is among the first ten. Guessing gives 0.29%. Places that score exactly the same as the right one share the rank between them; no such tie occurred in any satellite retrieval (0 of 15.5 million place lookups in 4,497 retrievals). Unless stated both pictures are of the same date, the score is radar to camera, and the figure is the mean over all pairings of the three radar and three camera runs.

**The quantity the ceiling theorem bounds.** The November theorem is not about retrieval. It bounds the mean canonical correlation between the two whitened embeddings: the average, over directions, of how strongly the two models vary together once each is turned to match the other as well as possible. It runs from 0 (unrelated) to 1 (identical up to a rotation). We fit the directions on the 4,040 tuning places and measure the correlation along them on the test places, so the figure is not flattered by fitting. Two models can retrieve perfectly and still be far from 1 on this quantity, if the directions they share are enough to tell places apart. We report it beside retrieval throughout, and call it the canonical correlation.

**Retrieval among nearby places.** Finding a place among 3,454 spread over the world can be done from climate and land cover alone. As a harder test, each place is also searched for among its 100 nearest test places only (the 100th is a median 256 km away). We report how often the right place is first (1% by guessing) and in the first ten (10% by guessing).

**Intervals.** The test places fall in 48 blocks of 5 degrees, and places in a block resemble each other. The three radar and three camera runs give nine pairings that are not nine independent measurements. Each 95% interval therefore comes from 2,000 resamples that draw blocks with replacement and, at the same time, radar runs and camera runs with replacement. Differences between two conditions are resampled together.

**Shared directions.** After whitening, the canonical correlations between two models are fitted on the tuning pictures and measured on test pictures. A direction is counted as shared when its correlation on the test pictures exceeds 0.5.

### 3.5 Networks trained on matched pairs: a floor under the ceiling

The ceiling of the November theorem is the canonical correlation between a finished model's embedding and the best possible prediction of it from the other sensor's picture. The best possible prediction cannot be computed for real sensors. But any network that reads the other sensor's picture is one such prediction, and none can exceed the ceiling. So whatever a trained network reaches is a floor under the ceiling, and its lead over the separately trained models, scored against the same finished model, is a gap that is certainly there. The floor says nothing about how much higher the ceiling is.

A fresh ResNet-50 is trained, on one sensor's pictures, to give the embedding that a finished good-views model of the other sensor gives for the same place. This uses matched radar and camera pairs, which the separately trained models never see. In the same-date version the target is the embedding of the same date; in the other-date version it is the embedding of the other date of a two-date pair. It sees the same places, dates and alterations as the good-views models, for the same number of steps, with mean squared difference as the loss. Its output on the test pictures is scored against the finished model's embedding by the measures of section 3.4. We also report the share: the fraction of the target's whitened embedding that the output reproduces through the best linear map (R squared, over all directions).

To find how much such a network's own design holds it back, we trained it in further ways on the 35,755 places, changing one thing at a time:

- the target whitened in every direction, as the scoring whitens it, instead of scaled by one overall factor;
- the pictures shown unaltered;
- both of these, and both at three times the training;
- the whitened target at three times the training, with altered pictures;
- runs 2 and 3 of each sensor's finished model as the target, instead of run 1;
- on all 144,178 places, the models trained on all places as the target.

Controls: the same training from the finished model's own sensor, where the whole embedding is available in the picture and a perfect network would score 1; scoring with places wrongly matched; and training on a third of the places and on all 144,178.

### 3.6 The listed world

To check what networks trained like ours reach when the answer is known, we built a small made-up radar world. It has eight ground cells, each empty or holding an object of height 1 or 2: 6,561 states. A picture is the noise-free range profile seen from the left or from the right, with shadow behind objects and tall objects displaced toward the sensor. Between the two views of a training pair each cell is redrawn with probability 0.3, which plays the part of a second date. Because every state can be listed, the best solution of the whitened objective, the best agreement any two models can reach, and the exact ceiling of section 3.5 can all be computed from the table of which pictures occur together. Three network designs are trained on it: a convolutional network, a transformer, and the convolutional network on pictures with their positions shuffled.

### 3.7 Compute

The listed world and the models on the held places were trained on one NVIDIA GPU in our own machine. Models on more places, the longer-trained models and the matched-pair networks were trained on NVIDIA A100 GPUs on Google Cloud, and embeddings were computed on NVIDIA L4 GPUs there.

## 4. Results in the listed world

In the listed world the whitened objective takes every network design to the exact solution, while LeJEPA approaches it only with long training: 6,000 steps leave separately trained left and right models at 38% top-10, against an exact best of 100%.

**Where the solution is unique.** For both views the correlations of the pairing table drop after 9 and after 16 directions (by 0.07 and 0.14) and are tied in blocks elsewhere. So a model with 16 outputs has one best solution, up to a rotation, and a model with 15 outputs must split a tied block.

**The whitened objective reaches it.** With the whitened objective, all three designs matched the exact 16 directions (mean canonical correlation 1.00, two runs each) and each other (100% top-10). At 15 outputs, 14 of 15 directions matched and the designs still agreed with each other at 97-100%. A left-view and a right-view model trained separately reached the exact best agreement between the two views, a mean canonical correlation of 0.85 and 100% top-10.

**LeJEPA gets there slowly.** Convolutional networks trained with LeJEPA, 16 outputs:

| Training steps | Model against exact solution (canonical correlation) | Two runs of the left model (top-10) | Left model against right model (top-10) | Left model against right model (canonical correlation) |
| --- | --- | --- | --- | --- |
| 6,000 | 0.56-0.59 | 78.3% | 38.0% | 0.50 |
| 24,000 | 0.86-0.88 | 96.1% | 77.9% | 0.67 |
| 96,000 | 0.90 | 96.4% | 86.2% | 0.71 |
| Exact best | 1.00 | 100% | 100% | 0.85 |

After 6,000 steps the transformer reached only 0.25-0.33 against the exact solution, and a convolutional network and a transformer agreed at 3-8%. After 96,000 steps all three designs reached 0.88-0.90 against the exact solution and agreed with each other at 92-96% top-10.

**A trained estimate of the ceiling always falls below the exact one.** Here the best possible prediction of the right-view model's embedding from the left view can be computed, so the method of section 3.5 can be checked against the truth. A network trained on up to 4,040 states, and scored on 1,000 states it never saw, was below the exact ceiling in every case (ranges are over 500, 1,500 and 4,040 training states and two runs):

| Target model | Exact ceiling: canonical correlation | Trained network | Exact ceiling: share | Trained network | Exact ceiling: top-10 | Trained network |
| --- | --- | --- | --- | --- | --- | --- |
| Whitened objective, 6,000 steps | 0.92 | 0.82-0.84 | 0.85 | 0.68-0.73 | 100% | 86.7-89.8% |
| LeJEPA, 6,000 steps | 0.97 | 0.88-0.93 | 0.94 | 0.79-0.86 | 100% | 99.4-100% |
| LeJEPA, 24,000 steps | 0.92 | 0.82-0.84 | 0.86 | 0.69-0.72 | 100% | 92.8-94.3% |
| LeJEPA, 96,000 steps | 0.92 | 0.82-0.83 | 0.86 | 0.68-0.71 | 100% | 92.0-94.3% |

The trained network falls 0.04 to 0.10 short in canonical correlation and 0.07 to 0.18 short in share. It is a floor, as section 3.5 says it must be, and the distance from the floor to the truth is not small or constant. The shortfall on the satellites cannot be read off from these figures, because the pictures and the learning problem differ. In one case the network retrieves perfectly (100% top-10) while falling 0.07 short in share: retrieval and the theorem's quantity are different measures.

Many states of this world produce the same picture (the 6,561 states give 2,584 distinct pictures on each side), so tied scores are common here: 295 of the 1,000 test states have a tie. Ties share the rank, as in section 3.4.

## 5. Results on the satellites

Separately trained radar and camera models reach a canonical correlation of 0.31 and 26.4% top-10 retrieval when trained on good views; a network trained on matched pairs reaches 0.52 and about 50% against the same target models.

### 5.1 Good views bring separately trained sensors together

Radar to camera on 3,454-place pools of new test places, 35,755 training places, LeJEPA, mean of nine run pairings with its 95% interval:

| How each model was trained | Top-10 | Canonical correlation | First among 100 nearest places |
| --- | --- | --- | --- |
| Not trained | 0.6% (0.5 to 0.7) | 0.02 | 1.5% |
| One picture, twice | 0.5% (0.4 to 0.6) | 0.01 | 1.3% |
| Bad views: one picture, altered twice | 3.3% (2.5 to 4.4) | 0.09 | 4.2% |
| Two dates, not altered | 14.0% (10.0 to 17.0) | 0.20 | 16.7% |
| Good views: two dates, each altered | 26.4% (21.9 to 30.1) | 0.31 | 25.0% |
| Good views, whitened objective | 26.9% (22.1 to 30.7) | 0.35 | 25.6% |
| Good views, places wrongly matched | | 0.00 | |
| Two runs of the camera model, good views | 95.5% | 0.77 | 90.3% |
| Two runs of the radar model, good views | 98.1% | 0.79 | 95.5% |

Good views raise retrieval by 23.0 points over bad views (interval 18.2 to 26.9), eight times as much. Two dates and the alteration are each needed: good views are 12.4 points above two unaltered dates (10.5 to 14.5), and alteration alone gives 3.3%. The two training objectives do not differ: the whitened objective is 0.5 points above LeJEPA (-1.1 to 2.5). With the whitened objective the other rows are 2.1% (one picture twice), 4.5% (bad views) and 8.7% (two unaltered dates).

Agreement is not only a matter of telling regions apart. Among its 100 nearest places, a radar picture finds the right camera picture first in 25.0% of cases with good views, against 1% by guessing and 4.2% with bad views, and in the first ten in 63.8%.

The intervals are wide because the test places fall in only 48 blocks. The differences are much better determined than the levels, because both conditions are scored on the same places.

**Which alteration does the work.** With two dates and one alteration only, LeJEPA models reach 15.6% with zoom, 22.2% with flips and 28.3% with the shift, against 26.4% with all three.

**Number of outputs.** Good-views models with 16 outputs agree at 12.5%, with 32 at 23.1%, and with 128 at 26.4%.

**One tenth of training.** After 1,953 steps the order is different. LeJEPA: bad views 1.9%, two dates 11.7%, good views 4.6%. Whitened objective: 2.4%, 10.6% and 7.2%. Unaltered pairs of dates bring the sensors together early, and the alteration pays off only later in training.

**Agreement falls as the inputs share less.** Whitened models trained on two unaltered dates, top-10 between the two models named:

| Two models | Top-10 |
| --- | --- |
| Two runs, radar, both channels | 74.3% |
| Two runs, radar, VV channel only | 69.3% |
| Two runs, camera, all bands | 63.7% |
| Camera, 4 bands, against camera, all bands | 60.1% |
| Radar, one channel, against radar, both | 49.4% |
| Camera, bands 2, 3, 4 and 8, against the other 8 bands | 35.8% |
| Radar VV against radar VH | 31.8% |
| Radar against camera | 8.7% |

### 5.2 Separate training falls at least 0.21 short of the ceiling

Every row of this table is scored against the same finished model: run 1 of the camera model (left pair of columns) or run 1 of the radar model (right pair). All are trained on the 35,755 places and scored on the same date.

| What is scored against the finished model | Camera target: top-10 | Camera target: canonical correlation | Radar target: top-10 | Radar target: canonical correlation |
| --- | --- | --- | --- | --- |
| Separately trained models of the other sensor (three runs) | 26.2% (21.9 to 29.6) | 0.31 | 26.3% (21.8 to 29.8) | 0.31 |
| Matched-pair network | 48.6% (40.4 to 54.4) | 0.52 | 52.2% (45.0 to 57.2) | 0.52 |
| Matched-pair network, target whitened | 50.7% (42.2 to 56.4) | 0.52 | 52.2% (44.8 to 57.2) | 0.52 |
| The same at three times the training | 42.3% | 0.46 | 46.3% | 0.48 |
| Matched-pair network, pictures unaltered | 35.7% | 0.42 | 37.9% | 0.42 |
| Unaltered pictures and whitened target | 35.2% | 0.42 | 36.8% | 0.42 |
| The same at three times the training | 33.5% | 0.40 | 35.6% | 0.39 |
| Network on the target's own sensor | 97.5% | 0.93 | 99.3% | 0.94 |
| The same, unaltered pictures and whitened target | 99.2% | 0.92 | 99.7% | 0.95 |

**The floor and the gap.** The best matched-pair network reaches a canonical correlation of 0.522 against the camera target and 0.524 against the radar target. The separately trained models reach 0.309 and 0.310 against the same targets. The ceiling of the November theorem is therefore at least 0.52, and separate training is at least 0.21 short of it. In retrieval the network is 22.4 points ahead against the camera target (interval 17.8 to 25.9) and 26.0 against the radar target (22.1 to 29.2). Scored with places wrongly matched, every network gives 0.2 to 0.4%.

**The gap does not depend on which finished model is the target.** Against runs 2 and 3 of the camera model the network reaches 49.9% and 48.8% (canonical correlation 0.51 and 0.51), where the separately trained radar models reach 27.3% and 25.5%. Against runs 2 and 3 of the radar model it reaches 51.2% and 51.6% (0.52 and 0.51), where the separately trained camera models reach 26.1% and 25.7%. Across the six targets the network leads by 22.4 to 26.0 points.

**What changes the network's score.** Whitening the target changes little (0.515 to 0.522 and 0.517 to 0.524). Showing the pictures unaltered makes the network much worse (48.6% to 35.7%, and 52.2% to 37.9%), and worse again with three times the training: without alteration it fits its training places and does not carry over to new ones. Alteration is not a handicap for this network; it is what lets it generalise. Training three times as long, with the whitened target and altered pictures, also lowers the network: 42.3% and 46.3% (intervals 34.3 to 47.8 and 39.2 to 51.2), still 16.0 and 20.0 points above the separately trained models (intervals 12.0 to 19.5 and 16.3 to 23.2). On a fixed set of places the network is best at the standard length of training; what raises it is more places.

**The network is a floor, not the ceiling.** From the target's own sensor, every part of the embedding is in the picture and a perfect network would score a canonical correlation of 1 and a share of 1. The network reaches 0.92 to 0.95 and a share of 0.85 to 0.89, while retrieving at 97.5 to 99.7%. So this kind of network leaves 0.05 to 0.08 of canonical correlation unexplained even when nothing is missing from its input, and the 0.48 it leaves unexplained across sensors cannot be put down to the sensors alone. How much of it is out of the other sensor's reach is not measured here.

**The comparison does not depend on how the network's output is scored.** Scoring the network's output directly in the target's own whitened coordinates, with no whitening of the output and no rotation, gives 51.8% and 53.2%, against 48.6% and 52.2% by the standard measure. Among the 100 nearest places the network finds the right place first in 40.9% and 45.1% of cases, where the separately trained models reach 25.0% and 23.2%.

**More places raise the floor.** The network as first trained, same date, against run 1 of each sensor's 35,755-place model:

| Training places | Camera target: top-10 | Canonical correlation | Share | Radar target: top-10 | Canonical correlation | Share |
| --- | --- | --- | --- | --- | --- | --- |
| 11,918 | 34.7% | 0.41 | 0.19 | 37.8% | 0.41 | 0.20 |
| 35,755 | 48.6% | 0.52 | 0.28 | 52.2% | 0.52 | 0.30 |
| 144,178 | 55.6% | 0.56 | 0.33 | 59.7% | 0.58 | 0.36 |

The floor is still rising at 144,178 places, which is one more reason it is not the ceiling.

**All places, identical targets.** The models trained on all 144,178 places were also used as targets. Against run 1 of the all-places camera model, the separately trained all-places radar models reach 32.7% (canonical correlation 0.37) and a matched-pair network trained on all places reaches 59.4% (0.63). Against run 1 of the all-places radar model, the separately trained camera models reach 31.5% (0.37) and the network 61.4% (0.62). The intervals on the network's figures are 50.6 to 65.3 and 54.9 to 66.0. It leads the separately trained models by 26.7 points (21.6 to 30.3) and 29.9 points (25.9 to 33.3), and by 0.25 in canonical correlation. On 35,755 places the lead was 0.21. Four times the places raised the matched-pair network by more than they raised separate training, so the gap did not narrow. Among the 100 nearest places the all-places network finds the right place first in 48.2% and 50.9% of cases.

**Across dates.** With the target taken from the other date of the pair, the network reaches 46.3% and 46.7% on 35,755 places (canonical correlation 0.50 and 0.49) and 53.3% and 56.1% on all places. The separately trained models reach 24.2% and 25.2% against the same targets. From the target's own sensor the other date's embedding is found at 74.9% and 74.0%, with a canonical correlation of 0.76 and 0.71 and a share of 0.58 and 0.47. A model's embedding of a place on one date is therefore only partly recoverable from a picture of another date by this kind of network. How much of the rest is specific to the date and how much is the network's shortfall is not separated.

### 5.3 More places help only together with more training

(Figure: agreement against the number of training places. The values are in the table below.)

With steps scaled so that each size sees its places about 140 times:

| Training places | Top-10 | Canonical correlation | Gain in top-10 over the size above |
| --- | --- | --- | --- |
| 3,973 | 6.8% (5.7 to 8.1) | 0.15 | |
| 11,918 | 17.0% (14.1 to 19.5) | 0.25 | 10.2 (8.0 to 12.0) |
| 35,755 | 26.4% (21.9 to 30.1) | 0.31 | 9.4 (7.3 to 11.4) |
| 71,661 | 30.2% (25.7 to 33.8) | 0.35 | 3.9 (2.3 to 5.3) |
| 144,178 | 32.4% (28.0 to 35.9) | 0.37 | 2.1 (1.0 to 3.4) |

Two runs of one sensor agree at 97.6 to 99.1% at the two largest sizes (canonical correlation 0.90).

**Places and steps were raised together, and it is the combination that helps.** At an equal 19,531 steps, 144,178 places are 0.8 points ahead of 35,755 (interval -1.0 to 2.6) and 71,661 places are 2.0 ahead (0.7 to 3.4). At about 58,600 steps, 144,178 places are 8.6 points ahead of 35,755 (7.0 to 10.1). So more places do little at a fixed short amount of training, and more when training is long.

**More training on the same places lowers agreement.** Trained three times as long on 35,755 places, agreement peaks at 26.6% after 182 passes over the places and ends at 23.4%, 2.9 points below the standard training (interval 1.2 to 4.9), while two runs of one sensor rise to 97.4% (camera) and 98.6% (radar). At the two smaller sizes agreement also peaks and falls back: 8.3% after 252 passes over 3,973 places, 18.0% after 210 passes over 11,918. At 144,178 places agreement stops rising after about 110 passes and holds at 32.0 to 32.5% to the end.

These runs do not separate the number of distinct places, the number of training steps and the size of the network from each other fully, and they do not show where agreement would level off with still more places. They are not a measurement of an upper limit.

With half the training pairs drawn from two dates and half from one picture, agreement is 20.8%, between all two-date pairs (26.4%) and none (3.3%), while two runs of one sensor agree at 99.5 to 99.8%.

### 5.4 Shared directions

Counting directions with a canonical correlation above 0.5 on the test pictures, radar and camera models share 9.1, 20.7, 34.7, 40.2 and 47.5 of 128 directions at the five sizes. Three times the training leaves it at 34.8; half the pairs from two dates gives 29.2.

What the camera shares with radar is partly what it shares with another camera network. A whitened ResNet-50 camera model shares 38 directions with a whitened radar model and 40 with a ViT-S/16 camera model. The two sets overlap by 21.2 directions, against 11.9 expected by chance and 38 if one held the other. Seen from the radar model, 17 directions are shared with the ViT camera model, and 15.9 of them lie inside the 38 shared with the ResNet camera model (5.0 by chance). Two runs of the same camera model share 125 directions.

## 6. Discussion

Separate training on good views brings a radar model and a camera model a real part of the way together, and leaves a measurable part of the agreement the two sensors allow unused.

**Good views work.** Pairs of dates raise radar to camera retrieval by 23 points over altered copies of one picture, and the gain survives restricting the search to places a few hundred kilometres apart. This is the direction the October theorem predicts.

**A gap that is certainly there.** A network shown matched pairs reaches a canonical correlation of 0.52 with a finished model of the other sensor, where the separately trained models reach 0.31. Since the theorem's ceiling cannot be below what any network reaches, at least 0.21 of achievable agreement is not found by separate training. This does not depend on the matched-pair network being good: every shortcoming it has makes the stated gap smaller than the true one. The gap is the same against three independently trained targets of each sensor, and it is 0.25 when everything is trained on all 144,178 places.

**The ceiling itself is not measured.** The matched-pair network is still improving with more places, falls back when trained longer on the same places, and leaves 0.05 to 0.08 unexplained from a model's own pictures, where nothing is missing. In the listed world the same method falls 0.04 to 0.10 below a ceiling that is known exactly. We therefore do not claim how much of each model's embedding is beyond the other sensor's reach. The experiments show that much of the disagreement between separately trained models is avoidable, and do not show how much is unavoidable.

**The gap is not mainly the training objective.** In the listed world, the whitened objective reaches the exact solution where LeJEPA needs long training to approach it. On the satellites the two give the same retrieval (a difference of 0.5 points, interval -1.1 to 2.5). The slow convergence of LeJEPA seen in the listed world does not explain the satellite gap.

**The theorem is not contradicted, because its conditions are not shown to hold here.** The October theorem assumes views that share nothing but the state of the world, and a unique best solution. Two readings of our views are possible, and neither meets these conditions cleanly. If the state is the place, two dates of a place are two observations of the same state, and Li (2026) shows that such pairs leave many equally good solutions, so nothing forces two models to the same one. If the state is the whole physical scene, vegetation, water, soil moisture and buildings change between dates, and the two dates are not the same state. Our measurements fit the second reading in part: from a model's own sensor, the other date's embedding is recovered at a canonical correlation of 0.71 to 0.76. The finding that pairs of dates raise agreement stands on its own. The stronger statement, that pairs of dates are the good views of the theorem, is not established, and so the gap is not a counterexample. The only place we tested the theorem under its own conditions is the listed world, where the whitened objective reached the exact answer.

**More places help through longer training.** More places at the same number of steps add almost nothing; more steps on the same places lower agreement between sensors while each sensor's own runs keep converging. The models go on learning what is stable within a sensor after what is shared across sensors has stopped growing, and more distinct places delay that point.

**What is shared across sensors overlaps with what camera networks share.** The directions a camera ResNet shares with radar overlap the directions it shares with a camera transformer about twice as often as chance, and almost all the directions radar shares with the camera transformer lie among those it shares with the camera ResNet.

**Unaltered dates act early.** After one tenth of training, two unaltered dates give more agreement than two altered dates (11.7% against 4.6% with LeJEPA). By the end the order reverses (14.0% against 26.4%).

**The open question.** The matched-pair network uses the one thing separate training is denied. Whether views can be designed that recover the gap without matched pairs is the question these results leave.

## 7. Limits

- One dataset, one pair of sensors, and one network family for the main models (ResNet-50 with 128 outputs, 256 places a step, the same learning rate and LeJEPA weight at every size). No setting was tuned for a size or a sensor.
- The matched-pair networks give a floor under the ceiling and not the ceiling. Each is one training run of one network design. Their consistency is shown across three target models, not across repeated runs against one target.
- The test places fall in 48 blocks of 5 degrees, so the intervals on levels are wide. Intervals resample blocks and training runs; with two or three runs per sensor the run-to-run part is coarse.
- The two largest sizes have two runs per sensor. The other separately trained figures are means over three runs per sensor.
- The same test places were used to score every model and every snapshot of training. No further untouched set of places was held back for the final figures.
- Top-10 retrieval among 3,454 places depends on the pool size. Every comparison here uses the same pools.
- Test places lie in separate regions but come from the same archive and the same seasonal sampling as the training places.
- Models on all places were trained for about 140 passes; their agreement had levelled off but not peaked. Places, steps and network size are not varied independently.
- The listed world is small and free of noise. It tests the training and measuring methods, not radar.

## 8. Data and code

The code is in the repository OpenXeroth/platonic-views at commit `dfcbb37`: the listed world in `stage0/world.py`, training in `src/platonic_views/sat.py` and `stage1.py`, the cloud jobs in `gcp/`, scoring in `analysis/stage1_score.py`. Every number in sections 4 and 5 is in the repository OpenXeroth/platonic-views-results: the listed world in `stage0/`, the satellite scores in `stage1/score/20261213T181538/` (`stage1_score.json` and its log), with a table there that maps each section of this paper to its file. The satellite data is SSL4EO-S12 v1.1 (Blumenstiel and others, 2025).

## References

- Balestriero and LeCun (2025). [LeJEPA: Provable and Scalable Self-Supervised Learning Without the Heuristics](https://arxiv.org/abs/2511.08544).
- Balestriero and LeCun (October 2026). [Proving and Improving the Platonic Representation Hypothesis with JEPAs](https://arxiv.org/abs/2610.39302).
- Balestriero and LeCun (November 2026). [Platonic Reasoning](https://arxiv.org/abs/2611.41696).
- Blumenstiel, Ait Ali Braham, Albrecht, Maurogiovanni and Fraccaro (2025). [SSL4EO-S12 v1.1](https://arxiv.org/abs/2503.00168).
- Cabannes, Kiani, Balestriero, LeCun and Bietti (2023). [The SSL Interplay: Augmentations, Inductive Bias, and Generalization](https://proceedings.mlr.press/v202/cabannes23a.html). ICML.
- Chen and Bonner (2025). [Universal dimensions of visual representation](https://pmc.ncbi.nlm.nih.gov/articles/PMC12219468/). Science Advances 11(27).
- Daunhawer and others (2023). [Identifiability Results for Multimodal Contrastive Learning](https://arxiv.org/abs/2303.09166).
- Duraphe and others (2026). [Shared Geometry Is Not Shared Physics](https://arxiv.org/abs/2610.04130).
- Gokmen and others (2026). [DuoJEPA: Cross-Modal Translation Between Unaligned Self-Supervised Embedding Spaces](https://arxiv.org/abs/2611.15968).
- Huh, Cheung, Wang and Isola (2024). [The Platonic Representation Hypothesis](https://arxiv.org/abs/2405.07987).
- Johnson, El Hanchi and Maddison (2022). [Contrastive Learning Can Find An Optimal Basis For Approximately View-Invariant Functions](https://arxiv.org/abs/2210.01883).
- Koepke, Zverev, Ginosar and Efros (2026). [Back into Plato's Cave: Examining Cross-modal Representational Convergence at Scale](https://arxiv.org/abs/2604.18572).
- Li (2026). [Same-State Pairs Make One JEPA Proof of the Platonic Representation Hypothesis Vacuous](https://arxiv.org/abs/2611.16182).
- Liang and others (2023). [Factorized Contrastive Learning](https://arxiv.org/abs/2306.05268).
- Mahner, Roth, Lam, Bonner, Pereira and Hebart (2026). [Characterizing universal object representations across vision models](https://neurips.cc/virtual/2026/poster/156019). NeurIPS.
- Radwan (2026). [The Cross-Architecture Substrate](https://arxiv.org/abs/2606.07882).
- Saunshi and others (2022). [Understanding Contrastive Learning Requires Incorporating Inductive Biases](https://proceedings.mlr.press/v162/saunshi22a.html). ICML.
- Shihata (2026). [The Alignment Redundancy Bound and Decomposed JEPAs](https://arxiv.org/abs/2611.16639).
- Tjandrasuwita, Ekbote, Ziyin and Liang (2025). [Understanding the Emergence of Multimodal Representation Alignment](https://arxiv.org/abs/2502.16282).
- Xu (2026). [Good Views Are Not Enough: Global Counterexamples for Gaussian-Regularized JEPAs](https://arxiv.org/abs/2611.12137).
- Yao and others (2024). [Multi-View Causal Representation Learning with Partial Observability](https://arxiv.org/abs/2311.04056).
