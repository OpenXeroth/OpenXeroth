# Supplementary Information

Draft of 21 December 2026. Not peer reviewed.

Graham Wallington and Jackie Lighten, Xeroth AI Limited, United Kingdom

Supplementary Information for the paper “A test of the Platonic Representation Hypothesis on real views of the world: how far can separately trained radar and camera neural networks agree on what they see?”.

This document accompanies the main paper. It gives the settings of every experiment, the results for every model that was trained and scored, every interval that was computed, and the complete results of the toy world. The main paper reports a selection of these values. All values are taken directly from the result files in the repository OpenXeroth/platonic-views-paper (the score file of 14 December 2026, the file for the unused places of 13 December 2026, the four files of the toy world, and the file of its repeat on a CPU of 19 December 2026). Terms are used as defined in the main paper. Top-10 retrieval is the percentage of test places for which the picture of the same place from the other model is ranked in the first ten of the 3,454 candidates in its pool (0.29% by chance), and the mean correlation is close to 0 for unrelated embeddings, is 1 for embeddings that are identical up to a rotation, and can in principle be negative. Intervals are 95% intervals from 2,000 resamples of the 48 blocks that hold the test places and of the training runs (main paper, section 2.7). Where a table gives a range over pairings, a pairing is one radar run scored against one camera run.

## Contents

Supplementary Methods: sections 1 to 3. Supplementary Results: sections 4 to 12.

1. Settings of every experiment

2. Names used in the code and in this paper

3. Models trained and scored

4. Every training condition

5. Every matched-pair network

6. Separately trained models scored against the same anchor models

7. Alignment through training

8. Every interval on alignment between separately trained models

9. Shared directions

10. Further checks of how the figures are computed

11. Places that had played no part in the study

12. The toy world in full

Supplementary Tables 1 to 35 and Supplementary Figures 1 to 3 are placed in the sections to which they belong.

## Supplementary Methods

### 1. Settings of every experiment

Supplementary Tables 1 to 5 list every setting of the study with the file of the repository that holds it. The code is the complete record. Where a table and the code differ, the code is right.

| Setting | Value | Where in the code |
| :---- | :---- | :---- |
| Dataset | SSL4EO-S12 v1.1, training part, revision 97a91733db962222e1e6b40a836845ddbbb16b86 | ssl4eo.py: REPO, REVISION |
| Picture | 264 by 264 pixels at 10 m, four dates per place; the models read the central 128 by 128 window | plan.py: PICTURE, WINDOW |
| Bands | Camera (Sentinel-2): 12. Radar (Sentinel-1): 2 (VV, VH) | model.py: CHANNELS |
| Standardising | Each band has the mean subtracted and is divided by the standard deviation, both taken over the central windows of all four dates of the 35,755 training places of the first 118 files (143,020 pictures); the same values are used for every model. Pixels that are not finite are left out of these statistics and are set to the mean when a picture is read | model.py: to_input; sat.py: band_statistics, band_stats |
| Regions | The globe is cut into 5-degree blocks. A hash of each block's name puts it in training, tuning or test with probabilities of 80%, 10% and 10%; of the 583 blocks that hold places, 487, 48 and 48 fell to the three. Test blocks are kept whole. Places within 25 km of a test block, and training places within 25 km of a tuning block, are dropped | split.py |
| Training places | In a training block, with all four dates usable | sat.py: training_places |
| Usable date | The cloud mask supplied with the collection marks no pixel of the camera picture as missing, over the whole 264 by 264 picture, and the radar picture was taken within 15 days of the camera picture (store.py: enrich, MAX_GAP_DAYS). For training on two dates, both pictures of the later date must be at least 45 days after both pictures of the earlier date (pairs.py: MIN_SEPARATION); every pair of usable dates of every training, tuning and test place meets this, the closest being 59.7 days apart | store.py |
| Training sets | 3,973 and 11,918 places (a ninth and a third of 35,755, each inside the next), 35,755 (the first 118 files), 71,661 (the first 237 files), and 144,178 (all 477 files) | stage1.py: SMALL, HELD_TRAINING, models |
| Tuning places | 4,040 places, the first in a fixed random order of the 12,383 places with two usable dates in the tuning blocks of the 359 files not used before. The number 4,040 is that of the tuning places with two usable dates in the first 118 files | stage1.py: TUNE |
| Test places | 10,362 places in three pools of 3,454, the first in a fixed random order of the 10,536 places with two usable dates in the test blocks of those 359 files. The pool size is the number of test places with two usable dates in the first 118 files; with it the score expected by chance is 0.29% in every retrieval | stage1.py: POOL |
| Dates scored | For each tuning and test place, its two usable dates furthest apart. "Same date" uses the first for both models; "other date" uses the first for one and the second for the other | sat.py: evaluation; stage1.py: retrieval |

**Supplementary Table 1. Settings: data.**

| Setting | Value | Where in the code |
| :---- | :---- | :---- |
| Model design | torchvision ResNet-50, no pretrained weights; first layer replaced to take the sensor's bands; final layer removed (2,048 features) | model.py: backbone |
| Projector | Linear 2,048 to 2,048, batch norm, ReLU; linear 2,048 to 2,048, batch norm, ReLU; linear 2,048 to 128. The 128 outputs are the embedding | model.py: projector |
| Optimiser | AdamW, weight decay 0.0005 | sat.py; plan.py: WEIGHT_DECAY |
| Learning rate | 0.0005, rising in a straight line over the first 2% of steps, then falling on a cosine to one thousandth of that | plan.py: LR, WARMUP; common.py: lr_at |
| Step | 256 places, two views of each (512 pictures) | plan.py: SAT_PLACES_PER_STEP |
| Length | About 140 passes over each set: 2,170, 6,510, 19,531, 39,144 and 78,757 steps for 3,973, 11,918, 35,755, 71,661 and 144,178 places. The two smaller sets are also trained for 19,531 steps, about 1,259 and 420 passes. Three times the training: 58,593 steps on 35,755 places | plan.py: SAT_STEPS; stage1.py: scaled_steps |
| Precision | bfloat16 mixed precision for the network; the LeJEPA loss and the loss of the matched-pair network in 32-bit, the whitened loss in 64-bit | sat.py: train |
| Saved copies | At one tenth of training for every model. Also every 1,953 steps, and at step 19,531 where training is longer than that, for the models that varied the amount of data, the length of training or the proportion of good views, and for the matched-pair networks | plan.py: EARLY_POINT; stage1.py: SNAP, snap_steps |
| Starting weights | Fixed by run number and sensor: the same for every rule of a run and sensor, different between the two sensors | model.py: sensor_seed |
| LeJEPA objective | 0.95 by invariance + 0.05 by SIGReg. Invariance: mean squared distance of each view's embedding from the mean of the two views. SIGReg: the Epps-Pulley statistic on 1,024 random directions, redrawn each step, 17 points on the range 0 to 3 | sigreg.py; plan.py: LAM, SLICES |
| Whitened objective | With S the pooled covariance of the two views' embeddings and C their cross-covariance: 128 minus the trace of the inverse of S multiplied by C | sigreg.py: white_loss |

**Supplementary Table 2. Settings: model design and training.**

| Setting | Value | Where in the code |
| :---- | :---- | :---- |
| Network, optimiser, learning rate, step, length | As above | sat.py: train_ceiling |
| Input | The first date of each pair in the good-views training order of the same run number, altered as the good-views models' pictures are | sat.py: train_ceiling |
| Anchor | The anchor model's embedding of that date (same-date version) or of the pair's other date (other-date version) | the same |
| Anchor scaling | Mean subtracted and divided by one number, the root of the mean variance over directions, both from the training places. "Anchor whitened": mean subtracted and whitened in full on the training places | the same: target_whiten |
| Loss | Mean squared difference between the 128 outputs and the anchor | the same |
| Unaltered pictures | No zoom, flips, brightness or contrast change | the same: alter false |
| Anchor models | Run 1 of the good-views model of the other sensor trained on 35,755 places; runs 2 and 3 for the two further anchors; run 1 of the all-places models for the all-places networks | stage1.py: TARGET, ceiling_variants |
| The 38 matched-pair networks | Listed with their scores in Supplementary Table 11 | results/stage1/score/ |

**Supplementary Table 3. Settings: the matched-pair network.**

| Setting | Value | Where in the code |
| :---- | :---- | :---- |
| Whitening | Each model's embeddings have the mean subtracted and are multiplied by the inverse square root of their covariance, both from its embeddings of the 4,040 tuning places on both dates | stage1.py: whitener |
| Rotation | Orthogonal Procrustes on the first 1,000 tuning places | stage1.py: retrieval, FIT |
| Retrieval | Cosine similarity between each test picture of model a, rotated, and every picture of model b in the same pool of 3,454. Reported: share of places with the picture of the same place in the first ten. A place scoring exactly the same as the right one counts half a rank | stage1.py: retrieval |
| Canonical correlation | Directions fitted on all tuning places as the singular directions of the cross-covariance of the two whitened embeddings on the scored date (the whitening uses both dates, so these are close to, but not exactly, that date's canonical directions); the correlation along each is measured on the test places; the mean over the 128 directions is reported | stage1.py: alignment |
| 100 nearest places | By great-circle distance within the pool, the place itself included | analysis/stage1_score.py: load_geo |
| Share, and retrieval through a fitted linear map | A linear map with an intercept is fitted on the 4,040 tuning places from the network's output to the anchor's whitened embedding. Share: R squared of its predictions on the test places, over all directions. The score file's direct_top10 is retrieval through that map | analysis/stage1_score.py: experiment_a |
| Shared directions | Canonical directions fitted on tuning places whose correlation on test places exceeds 0.5 (pool 0, both dates) | analysis/stage1_score.py |
| Run pairings | Every radar run against every camera run: nine pairings for three runs each, four for two | analysis/stage1_score.py: grid |
| Intervals | 2,000 resamples. Each draws the 48 five-degree blocks of the test places with replacement and, at the same draw, the radar runs and the camera runs with replacement. The 2.5th and 97.5th percentiles are reported. For a difference of two conditions with the same runs, both use the same draw | analysis/stage1_score.py: interval |

**Supplementary Table 4. Settings: scoring.**

| Setting | Value | Where in the code |
| :---- | :---- | :---- |
| World | 8 ground cells, each empty or holding an object of height 1 or 2: 6,561 states, equally likely | stage0/world.py |
| Picture | The noise-free range profile from the left or from the right, with shadow behind objects and tall objects displaced toward the sensor | render |
| Pair of views | Between the two views each cell is redrawn with probability 0.3 | P_CHANGE |
| Model designs | A 1-D convolutional network, a small transformer, and the convolutional network on pictures with their bins in a fixed shuffled order | world.py |
| Training | AdamW, learning rate 0.001 falling on a cosine to zero, weight decay 0.0001, 1,024 pairs a step; 6,000, 24,000 or 96,000 steps; the network in full 32-bit precision, the whitened loss in 64-bit; the LeJEPA term uses 256 random directions redrawn each step | train_jepa |
| Outputs | 16 (where the best solution is unique) and 15 (where it is tied) | world.py |
| Scoring | 4,040 tuning states and 1,000 test states, drawn once. Retrieval as on the satellites. Canonical correlations are fitted and measured on the same states: all 6,561 for a model against the exact solution, for two models against each other and for the exact ceiling, and the 1,000 test states for a matched-pair network | TUNE, TEST |
| Exact answers | From the table of which pictures occur together: the best embedding of each view, the best alignment between left and right, and the best prediction of the right model's embedding from the left picture | world.py |
| Trained estimate of the ceiling | A network trained on 500, 1,500 or 4,040 tuning states, 512 a step, same optimiser, two runs each | train_ceiling |

**Supplementary Table 5. Settings: the toy world.**

### 2. Names used in the code and in this paper

The result files name each condition and model as the code does. Supplementary Table 6 gives the correspondence, so that any figure in this document can be traced to its line in the score file.

| Name in the result files | Meaning in this paper |
| :---- | :---- |
| same | One date, no spatial change: one picture used for both views |
| standard | Bad views: two altered copies of one picture |
| dates | Two dates, no spatial change: two pictures of the place from different dates |
| dates_standard | Good views: two pictures of the place from different dates, each altered |
| A (as in sat/A/...) | The four conditions above trained with the LeJEPA objective on 35,755 places |
| W | The same four conditions trained with the whitened objective |
| views (dates_zoom, dates_flip, dates_shift, dim16, dim32) | Good views with one part of the spatial alteration only, or with 16 or 32 outputs in place of 128 |
| R, series | Models given part of a sensor's bands or channels (Supplementary Table 10) |
| M, vits16 | The camera model of a different design, a vision transformer (ViT-S/16) |
| s3973, s11918, held, p72k, all | Training sets of 3,973, 11,918, 35,755, 71,661 and 144,178 places |
| p140 | The two smallest sets trained for about 140 passes, like the larger sets |
| held-x3 | 35,755 places trained for three times the steps (58,593) |
| held-half | 35,755 places with half of the training pairs from two dates and half from one date |
| optical | The camera (Sentinel-2) |
| r1, r2, r3 | Runs 1, 2 and 3: separate trainings from different random starting weights |
| early, final, step N | A model scored at one tenth of its training, at the end, or at the copy saved at step N |
| A-cross, A2-cross | A matched-pair network whose input is one sensor and whose anchor is a model of the other sensor |
| A-own, A2-own | The control in which the network's input is the anchor model's own sensor |
| same, other (of a network) | The network is trained to reproduce the anchor model's embedding of the same date as the input, or of the other date of the pair |
| white | The anchor embedding was whitened before the network was trained |
| plain | The network was trained on unaltered input pictures |
| x3 | Three times the standard number of training steps |
| t2, t3 | The anchor model is run 2 or run 3 in place of run 1 |
| run2, run3 | The network itself trained again from different random starting weights |
| all-tall | Network trained on all 144,178 places against an anchor model also trained on all places |
| reference | Separately trained models scored against the same anchor model as a network |
| canonical | The mean correlation |
| wrongly matched | The control in which the test places of the two models are deliberately mismatched |
| direct_top10, share | Retrieval through a fitted linear map, and the share of the variance of the anchor's embedding that the map reproduces |
| near_top1, near_top10 | Retrieval with the candidates restricted to the 100 nearest test places: ranked first, and ranked in the first ten |

**Supplementary Table 6. Names in the result files and their meaning.**

### 3. Models trained and scored

The score file records every set of embeddings that was used to compute a figure: 811 sets, from 179 models, 6 of them untrained, where a model scored at several saved points of its training contributes one set for each point. Supplementary Table 7 counts them by kind.

| Kind of model | Models | Saved points scored |
| :---- | :---- | :---- |
| Good views on other numbers of places or lengths of training | 40 | 636 |
| Matched-pair networks | 38 | 38 |
| Good views with one part of the spatial alteration, or with 16 or 32 outputs | 30 | 30 |
| LeJEPA objective, four training conditions, 35,755 places | 24 | 42 |
| Whitened objective, four training conditions, 35,755 places | 24 | 42 |
| Models given part of a sensor's bands or channels | 12 | 12 |
| Untrained models (random starting weights) | 6 | 6 |
| Camera models of other designs or inputs (the vision transformer among them) | 5 | 5 |
| All | 179 | 811 |

**Supplementary Table 7. Models scored, by kind.** A saved point is a copy of a model kept during or at the end of its training and scored on the tuning and test places.

The score file also holds comparisons that involve camera models given pictures whose blocks of pixels had been rearranged in a fixed order. Those models are not described in the main paper, and their figures are not reported in this document.

## Supplementary Results

### 4. Every training condition

Supplementary Table 8 gives the alignment between separately trained radar and camera models for every training condition, all on 35,755 places. The range over pairings shows how far the figure depends on which radar run is scored against which camera run. A radar model and a camera model with the same run number were given the same places in the same order during training. For good views the nine pairings range from 25.0% to 27.4%, a spread of 2.4 points beside a gain of 23.0 points over bad views, so this shared order does not account for the differences between conditions.

| Training condition | Objective | Top-10, radar to camera (95% interval) | Range over pairings | Three test pools | Mean corr. | Ranked first among 100 nearest | Pairings |
| :---- | :---- | :---- | :---- | :---- | :---- | :---- | :---- |
| Untrained models | None | 0.6% (0.5 to 0.7) | 0.5 to 0.7 | 0.6, 0.6, 0.6 | 0.019 | 1.5% | 9 |
| One date, no spatial change | LeJEPA | 0.5% (0.4 to 0.6) | 0.4 to 0.6 | 0.4, 0.6, 0.5 | 0.010 | 1.3% | 9 |
| Bad views | LeJEPA | 3.3% (2.5 to 4.4) | 3.1 to 3.5 | 3.3, 3.5, 3.2 | 0.085 | 4.2% | 9 |
| Two dates, no spatial change | LeJEPA | 14.0% (10.0 to 17.0) | 12.6 to 14.9 | 13.8, 13.9, 14.2 | 0.202 | 16.7% | 9 |
| Good views | LeJEPA | 26.4% (21.9 to 30.1) | 25.0 to 27.4 | 26.2, 26.4, 26.5 | 0.309 | 25.0% | 9 |
| One date, no spatial change | Whitened | 2.1% | 1.8 to 2.6 | 2.1, 1.9, 2.3 |  |  | 9 |
| Bad views | Whitened | 4.5% | 4.2 to 4.8 | 4.4, 4.8, 4.5 |  |  | 9 |
| Two dates, no spatial change | Whitened | 8.7% | 8.4 to 9.0 | 8.6, 8.7, 8.7 |  |  | 9 |
| Good views | Whitened | 26.9% (22.1 to 30.7) | 26.2 to 27.7 | 26.7, 27.1, 26.8 | 0.348 | 25.6% | 9 |
| Two dates, zoom only | LeJEPA | 15.6% | 14.2 to 16.8 | 15.6, 15.4, 15.7 |  |  | 9 |
| Two dates, flips only | LeJEPA | 22.2% | 19.4 to 24.3 | 22.3, 21.7, 22.6 |  |  | 9 |
| Two dates, window moved by up to 16 pixels | LeJEPA | 28.3% | 27.5 to 29.3 | 28.5, 27.8, 28.6 |  |  | 9 |
| Good views, 16 outputs | LeJEPA | 12.5% | 11.8 to 13.3 | 12.7, 12.2, 12.5 |  |  | 9 |
| Good views, 32 outputs | LeJEPA | 23.1% | 22.3 to 23.7 | 22.9, 23.4, 23.1 |  |  | 9 |
| Half of the pairs from two dates | LeJEPA | 20.8% | 20.6 to 21.1 | 20.8, 20.4, 21.3 |  |  | 4 |
| Good views, three times the steps | LeJEPA | 23.4% (20.0 to 26.0) | 23.3 to 23.6 | 23.6, 23.1, 23.6 | 0.324 | 21.5% | 4 |

**Supplementary Table 8. Alignment between separately trained radar and camera models for every training condition.** 35,755 training places. Mean corr.: mean correlation. An empty cell means that the quantity was not computed for that condition.

Supplementary Table 9 sets the alignment between the two sensors beside the alignment between two runs of the same sensor, and gives the alignment between sensors after one tenth of training.

| Training condition | Objective | Two camera runs | Two radar runs | Radar to camera at one tenth of training | Radar to camera at the end of training |
| :---- | :---- | :---- | :---- | :---- | :---- |
| Bad views | LeJEPA |  |  | 1.9% | 3.3% |
| Two dates, no spatial change | LeJEPA | 94.0% | 89.6% | 11.7% | 14.0% |
| Good views | LeJEPA | 95.5% | 98.1% | 4.6% | 26.4% |
| Bad views | Whitened |  |  | 2.4% | 4.5% |
| Two dates, no spatial change | Whitened | 63.7% | 74.3% | 10.6% | 8.7% |
| Good views | Whitened | 90.8% | 95.3% | 7.2% | 26.9% |

**Supplementary Table 9. Top-10 retrieval between two runs of one sensor, and between sensors at one tenth and at the end of training.** 35,755 training places. Each figure for two runs of one sensor is the mean over the three pairs of runs.

Supplementary Table 10 gives the full series in which the inputs given to two models have progressively less in common.

| The two models compared | Top-10 retrieval | Range over pairings | Pairings |
| :---- | :---- | :---- | :---- |
| Two runs of the radar model, both channels | 74.3% | 74.0 to 74.6 | 3 |
| Two runs of the radar model, VV channel only | 69.3% | 69.0 to 69.5 | 3 |
| Two runs of the camera model, all bands | 63.7% | 58.2 to 72.8 | 3 |
| Camera model given 4 bands (2, 3, 4 and 8) against camera model given all 12 bands | 60.1% | 48.7 to 66.1 | 9 |
| Radar model given one channel against radar model given both | 49.4% | 45.4 to 53.0 | 18 |
| Camera model given bands 2, 3, 4 and 8 against camera model given the other 8 bands | 35.8% | 29.2 to 40.8 | 9 |
| Radar model given VV against radar model given VH | 31.8% | 30.9 to 32.7 | 9 |
| Radar model against camera model | 8.7% | 8.4 to 9.0 | 9 |

**Supplementary Table 10. Alignment as the inputs given to two models have less in common.** Whitened objective, two dates with no spatial change, 35,755 places.

### 5. Every matched-pair network

Supplementary Table 11 lists all 38 matched-pair networks that were trained, with every score that was computed for each. The first group has a model of the other sensor as its anchor; the last six rows are the control in which the network's input is the anchor model's own sensor. Each interval holds the network fixed and resamples the blocks of test places. The column headed wrong pairs is the control in which each picture is scored against the picture of a different place, and should be close to the 0.29% expected from random ranking.

| Input | Anchor model | Places | Date of anchor | Version | Top-10 (95% interval) | Wrong pairs | Linear map | Share | Mean corr. |
| :---- | :---- | :---- | :---- | :---- | :---- | :---- | :---- | :---- | :---- |
| Radar | Camera, run 1 | 11,918 | Same date | Standard | 34.7% (28.3 to 39.0) | 0.3% | 39.5% | 0.19 | 0.407 |
| Radar | Camera, run 1 | 35,755 | Same date | Standard | 48.6% (40.4 to 54.4) | 0.3% | 51.8% | 0.28 | 0.515 |
| Radar | Camera, run 1 | 35,755 | Same date | Unaltered input pictures | 35.7% (29.2 to 40.1) | 0.3% | 37.7% | 0.19 | 0.419 |
| Radar | Camera, run 1 | 35,755 | Same date | Standard, second training of the network | 49.7% (41.5 to 55.4) | 0.4% | 52.3% | 0.28 | 0.514 |
| Radar | Camera, run 1 | 35,755 | Same date | Standard, third training of the network | 49.8% (41.3 to 55.7) | 0.4% | 52.2% | 0.28 | 0.513 |
| Radar | Camera, run 2 | 35,755 | Same date | Standard | 49.9% (41.0 to 55.9) | 0.4% | 52.7% | 0.28 | 0.509 |
| Radar | Camera, run 3 | 35,755 | Same date | Standard | 48.8% (40.5 to 54.3) | 0.4% | 51.3% | 0.28 | 0.508 |
| Radar | Camera, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures, three times the steps | 33.5% (27.2 to 37.9) | 0.3% | 37.0% | 0.18 | 0.397 |
| Radar | Camera, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures | 35.2% (29.0 to 39.7) | 0.3% | 38.3% | 0.19 | 0.423 |
| Radar | Camera, run 1 | 35,755 | Same date | Anchor whitened, three times the steps | 42.3% (34.3 to 47.8) | 0.3% | 44.7% | 0.23 | 0.461 |
| Radar | Camera, run 1 | 35,755 | Same date | Anchor whitened | 50.7% (42.2 to 56.4) | 0.3% | 52.8% | 0.29 | 0.522 |
| Radar | Camera, run 1 | 144,178 | Same date | Standard | 55.6% (47.0 to 61.5) | 0.2% | 57.0% | 0.33 | 0.564 |
| Radar | Camera, run 1, trained on 144,178 places | 144,178 | Same date | Standard | 59.4% (50.6 to 65.3) | 0.3% | 60.7% | 0.38 | 0.627 |
| Radar | Camera, run 1 | 11,918 | Other date | Standard | 33.3% (27.4 to 37.3) | 0.4% | 38.0% | 0.18 | 0.399 |
| Radar | Camera, run 1 | 35,755 | Other date | Standard | 46.3% (39.0 to 51.2) | 0.4% | 49.0% | 0.26 | 0.504 |
| Radar | Camera, run 1 | 144,178 | Other date | Standard | 53.3% (45.2 to 58.6) | 0.4% | 54.4% | 0.31 | 0.555 |
| Camera | Radar, run 1 | 11,918 | Same date | Standard | 37.8% (31.4 to 42.3) | 0.3% | 41.0% | 0.20 | 0.405 |
| Camera | Radar, run 1 | 35,755 | Same date | Standard | 52.2% (45.0 to 57.2) | 0.3% | 53.2% | 0.30 | 0.517 |
| Camera | Radar, run 1 | 35,755 | Same date | Unaltered input pictures | 37.9% (31.0 to 42.7) | 0.2% | 41.2% | 0.22 | 0.423 |
| Camera | Radar, run 1 | 35,755 | Same date | Standard, second training of the network | 51.6% (44.2 to 56.7) | 0.2% | 53.6% | 0.30 | 0.518 |
| Camera | Radar, run 1 | 35,755 | Same date | Standard, third training of the network | 51.0% (43.6 to 56.0) | 0.3% | 53.2% | 0.29 | 0.514 |
| Camera | Radar, run 2 | 35,755 | Same date | Standard | 51.2% (44.0 to 56.4) | 0.2% | 52.8% | 0.30 | 0.515 |
| Camera | Radar, run 3 | 35,755 | Same date | Standard | 51.6% (44.1 to 56.8) | 0.3% | 53.1% | 0.30 | 0.514 |
| Camera | Radar, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures, three times the steps | 35.6% (28.8 to 40.4) | 0.3% | 39.3% | 0.20 | 0.394 |
| Camera | Radar, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures | 36.8% (30.2 to 41.4) | 0.3% | 40.0% | 0.21 | 0.421 |
| Camera | Radar, run 1 | 35,755 | Same date | Anchor whitened, three times the steps | 46.3% (39.2 to 51.2) | 0.3% | 48.8% | 0.26 | 0.476 |
| Camera | Radar, run 1 | 35,755 | Same date | Anchor whitened | 52.2% (44.8 to 57.2) | 0.2% | 53.8% | 0.30 | 0.524 |
| Camera | Radar, run 1 | 144,178 | Same date | Standard | 59.7% (52.8 to 64.5) | 0.3% | 60.8% | 0.36 | 0.579 |
| Camera | Radar, run 1, trained on 144,178 places | 144,178 | Same date | Standard | 61.4% (54.9 to 66.0) | 0.3% | 62.5% | 0.42 | 0.623 |
| Camera | Radar, run 1 | 11,918 | Other date | Standard | 35.5% (28.2 to 40.6) | 0.3% | 39.7% | 0.20 | 0.396 |
| Camera | Radar, run 1 | 35,755 | Other date | Standard | 46.7% (39.4 to 51.8) | 0.3% | 49.4% | 0.27 | 0.492 |
| Camera | Radar, run 1 | 144,178 | Other date | Standard | 56.1% (48.6 to 61.4) | 0.3% | 57.5% | 0.34 | 0.562 |
| Camera | Camera, run 1 | 35,755 | Same date | Standard | 97.5% (96.1 to 98.5) | 0.2% | 97.5% | 0.87 | 0.933 |
| Camera | Camera, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures | 99.2% (98.9 to 99.4) | 0.3% | 99.1% | 0.85 | 0.924 |
| Camera | Camera, run 1 | 35,755 | Other date | Standard | 74.9% (68.3 to 79.7) | 0.3% | 74.9% | 0.58 | 0.756 |
| Radar | Radar, run 1 | 35,755 | Same date | Standard | 99.3% (98.8 to 99.6) | 0.2% | 99.3% | 0.88 | 0.938 |
| Radar | Radar, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures | 99.7% (99.5 to 99.9) | 0.2% | 99.8% | 0.89 | 0.946 |
| Radar | Radar, run 1 | 35,755 | Other date | Standard | 74.0% (68.8 to 78.0) | 0.3% | 74.4% | 0.47 | 0.707 |

**Supplementary Table 11. Every matched-pair network.** Linear map: top-10 retrieval through a linear map fitted on the tuning places in place of whitening and a rotation. Share: the proportion of the variance of the anchor's whitened embedding that the map reproduces on the test places. Mean corr.: mean correlation with the anchor model.

Supplementary Table 12 gives the remaining measures for the same networks. The mean correlation with directions chosen on the test places themselves is the mean of the canonical correlations computed on the test places alone, and tends to overstate the population value because the directions are fitted to the places on which they are scored. It is not an upper limit on the mean correlation, which averages the correlation along each direction fitted on the tuning places separately: those directions are not uncorrelated with one another on the test places, so their average can exceed the test places' own canonical correlations, as it does in 13 of the 38 rows (12 at the precision shown). The column is given to show that the conclusions do not depend on where the directions are fitted.

| Input | Anchor model | Places | Date of anchor | Version | Mean corr. | Mean corr. with directions chosen on the test places | Ranked first among 100 nearest | In the first ten among 100 nearest |
| :---- | :---- | :---- | :---- | :---- | :---- | :---- | :---- | :---- |
| Radar | Camera, run 1 | 11,918 | Same date | Standard | 0.407 | 0.432 | 31.0% | 68.5% |
| Radar | Camera, run 1 | 35,755 | Same date | Standard | 0.515 | 0.513 | 40.9% | 76.8% |
| Radar | Camera, run 1 | 35,755 | Same date | Unaltered input pictures | 0.419 | 0.442 | 31.1% | 69.3% |
| Radar | Camera, run 1 | 35,755 | Same date | Standard, second training of the network | 0.514 | 0.516 | 41.1% | 77.5% |
| Radar | Camera, run 1 | 35,755 | Same date | Standard, third training of the network | 0.513 | 0.516 | 41.5% | 77.2% |
| Radar | Camera, run 2 | 35,755 | Same date | Standard | 0.509 | 0.512 | 42.1% | 77.0% |
| Radar | Camera, run 3 | 35,755 | Same date | Standard | 0.508 | 0.509 | 40.3% | 76.4% |
| Radar | Camera, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures, three times the steps | 0.397 | 0.424 | 30.2% | 66.9% |
| Radar | Camera, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures | 0.423 | 0.444 | 31.0% | 69.2% |
| Radar | Camera, run 1 | 35,755 | Same date | Anchor whitened, three times the steps | 0.461 | 0.469 | 34.9% | 72.4% |
| Radar | Camera, run 1 | 35,755 | Same date | Anchor whitened | 0.522 | 0.522 | 42.0% | 78.0% |
| Radar | Camera, run 1 | 144,178 | Same date | Standard | 0.564 | 0.555 | 46.3% | 79.8% |
| Radar | Camera, run 1, trained on 144,178 places | 144,178 | Same date | Standard | 0.627 | 0.608 | 48.2% | 81.4% |
| Radar | Camera, run 1 | 11,918 | Other date | Standard | 0.399 | 0.423 | 29.0% | 67.9% |
| Radar | Camera, run 1 | 35,755 | Other date | Standard | 0.504 | 0.502 | 38.3% | 75.7% |
| Radar | Camera, run 1 | 144,178 | Other date | Standard | 0.555 | 0.541 | 43.7% | 78.8% |
| Camera | Radar, run 1 | 11,918 | Same date | Standard | 0.405 | 0.426 | 33.8% | 69.4% |
| Camera | Radar, run 1 | 35,755 | Same date | Standard | 0.517 | 0.519 | 45.1% | 78.6% |
| Camera | Radar, run 1 | 35,755 | Same date | Unaltered input pictures | 0.423 | 0.442 | 34.2% | 69.1% |
| Camera | Radar, run 1 | 35,755 | Same date | Standard, second training of the network | 0.518 | 0.520 | 45.3% | 78.9% |
| Camera | Radar, run 1 | 35,755 | Same date | Standard, third training of the network | 0.514 | 0.516 | 44.5% | 78.2% |
| Camera | Radar, run 2 | 35,755 | Same date | Standard | 0.515 | 0.517 | 44.2% | 78.5% |
| Camera | Radar, run 3 | 35,755 | Same date | Standard | 0.514 | 0.516 | 44.6% | 78.2% |
| Camera | Radar, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures, three times the steps | 0.394 | 0.423 | 33.2% | 67.4% |
| Camera | Radar, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures | 0.421 | 0.440 | 33.5% | 68.3% |
| Camera | Radar, run 1 | 35,755 | Same date | Anchor whitened, three times the steps | 0.476 | 0.483 | 40.5% | 75.5% |
| Camera | Radar, run 1 | 35,755 | Same date | Anchor whitened | 0.524 | 0.525 | 45.9% | 78.8% |
| Camera | Radar, run 1 | 144,178 | Same date | Standard | 0.579 | 0.576 | 51.6% | 82.6% |
| Camera | Radar, run 1, trained on 144,178 places | 144,178 | Same date | Standard | 0.623 | 0.612 | 50.9% | 82.2% |
| Camera | Radar, run 1 | 11,918 | Other date | Standard | 0.396 | 0.421 | 31.6% | 67.3% |
| Camera | Radar, run 1 | 35,755 | Other date | Standard | 0.492 | 0.495 | 40.4% | 75.7% |
| Camera | Radar, run 1 | 144,178 | Other date | Standard | 0.562 | 0.562 | 48.8% | 80.7% |
| Camera | Camera, run 1 | 35,755 | Same date | Standard | 0.933 | 0.923 | 95.3% | 99.9% |
| Camera | Camera, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures | 0.924 | 0.916 | 97.0% | 99.9% |
| Camera | Camera, run 1 | 35,755 | Other date | Standard | 0.756 | 0.727 | 66.3% | 87.4% |
| Radar | Radar, run 1 | 35,755 | Same date | Standard | 0.938 | 0.935 | 98.0% | 99.9% |
| Radar | Radar, run 1 | 35,755 | Same date | Anchor whitened, unaltered input pictures | 0.946 | 0.945 | 98.8% | 100.0% |
| Radar | Radar, run 1 | 35,755 | Other date | Standard | 0.707 | 0.722 | 68.6% | 90.8% |

**Supplementary Table 12. Further measures for every matched-pair network.** Mean corr.: mean correlation with the anchor model.

### 6. Separately trained models scored against the same anchor models

Supplementary Table 13 gives the scores of separately trained models against each anchor model that a network was trained to reproduce. These are the figures with which the networks of Supplementary Table 11 are compared. Unless a row says otherwise, the anchor model was trained on 35,755 places, so rows in which the separately trained models were trained on a different number of places compare models of unequal training.

| Models | Their training places | Anchor model | Date of anchor | Top-10 (95% interval) | Mean corr. | Ranked first among 100 nearest | Runs |
| :---- | :---- | :---- | :---- | :---- | :---- | :---- | :---- |
| Radar | 3,973 | Camera, run 1 | Same date | 10.3% (9.0 to 11.6) | 0.200 | 11.5% | 3 |
| Radar | 3,973 | Camera, run 1 | Other date | 9.6% (8.2 to 10.8) | 0.193 | 10.7% | 3 |
| Radar | 11,918 | Camera, run 1 | Same date | 19.5% (16.4 to 21.9) | 0.272 | 19.5% | 3 |
| Radar | 11,918 | Camera, run 1 | Other date | 18.4% (15.5 to 20.8) | 0.267 | 17.9% | 3 |
| Radar | 35,755 | Camera, run 1 | Same date | 26.2% (21.9 to 29.6) | 0.309 | 25.0% | 3 |
| Radar | 35,755 | Camera, run 1 | Other date | 24.2% (19.9 to 27.3) | 0.303 | 23.3% | 3 |
| Radar | 35,755, three times the steps | Camera, run 1 | Same date | 26.4% (21.6 to 30.0) | 0.325 | 24.2% | 2 |
| Radar | 35,755, three times the steps | Camera, run 1 | Other date | 24.8% (20.6 to 28.0) | 0.322 | 23.3% | 2 |
| Radar | 71,661 | Camera, run 1 | Same date | 30.4% (24.8 to 34.6) | 0.339 | 27.5% | 2 |
| Radar | 71,661 | Camera, run 1 | Other date | 28.5% (23.4 to 32.2) | 0.334 | 25.9% | 2 |
| Radar | 144,178 | Camera, run 1 | Same date | 32.8% (26.4 to 37.4) | 0.353 | 28.7% | 2 |
| Radar | 144,178 | Camera, run 1 | Other date | 30.4% (24.7 to 34.6) | 0.347 | 26.7% | 2 |
| Radar | 35,755 | Camera, run 2 | Same date | 27.3% (22.1 to 31.4) | 0.314 | 26.2% | 3 |
| Radar | 35,755 | Camera, run 2 | Other date | 25.7% (20.7 to 29.4) | 0.307 | 24.3% | 3 |
| Radar | 35,755 | Camera, run 3 | Same date | 25.5% (21.5 to 28.6) | 0.305 | 23.9% | 3 |
| Radar | 35,755 | Camera, run 3 | Other date | 23.6% (19.7 to 26.6) | 0.301 | 22.6% | 3 |
| Camera | 3,973 | Radar, run 1 | Same date | 11.4% (9.6 to 13.0) | 0.211 | 12.4% | 3 |
| Camera | 3,973 | Radar, run 1 | Other date | 10.9% (8.9 to 12.5) | 0.202 | 11.8% | 3 |
| Camera | 11,918 | Radar, run 1 | Same date | 21.6% (17.8 to 24.6) | 0.279 | 19.6% | 3 |
| Camera | 11,918 | Radar, run 1 | Other date | 20.4% (17.0 to 22.8) | 0.269 | 19.0% | 3 |
| Camera | 35,755 | Radar, run 1 | Same date | 26.3% (21.8 to 29.8) | 0.310 | 23.2% | 3 |
| Camera | 35,755 | Radar, run 1 | Other date | 25.2% (21.0 to 28.9) | 0.302 | 22.5% | 3 |
| Camera | 35,755, three times the steps | Radar, run 1 | Same date | 21.0% (18.4 to 22.9) | 0.292 | 18.8% | 2 |
| Camera | 35,755, three times the steps | Radar, run 1 | Other date | 20.4% (17.5 to 22.4) | 0.287 | 18.4% | 2 |
| Camera | 71,661 | Radar, run 1 | Same date | 25.4% (21.8 to 28.3) | 0.312 | 22.0% | 2 |
| Camera | 71,661 | Radar, run 1 | Other date | 24.2% (21.0 to 26.7) | 0.304 | 21.1% | 2 |
| Camera | 144,178 | Radar, run 1 | Same date | 22.9% (20.3 to 25.0) | 0.307 | 19.4% | 2 |
| Camera | 144,178 | Radar, run 1 | Other date | 21.4% (18.8 to 23.5) | 0.300 | 18.8% | 2 |
| Camera | 35,755 | Radar, run 2 | Same date | 26.1% (21.4 to 29.7) | 0.311 | 22.9% | 3 |
| Camera | 35,755 | Radar, run 2 | Other date | 25.0% (20.1 to 28.8) | 0.301 | 22.3% | 3 |
| Camera | 35,755 | Radar, run 3 | Same date | 25.7% (21.2 to 29.4) | 0.307 | 22.8% | 3 |
| Camera | 35,755 | Radar, run 3 | Other date | 24.9% (20.4 to 28.4) | 0.299 | 22.1% | 3 |
| Radar | 144,178 | Camera, run 1, trained on 144,178 places | Same date | 32.7% (28.0 to 36.3) | 0.371 | 28.5% | 2 |
| Radar | 144,178 | Camera, run 1, trained on 144,178 places | Other date | 30.9% (26.0 to 34.5) | 0.368 | 26.8% | 2 |
| Camera | 144,178 | Radar, run 1, trained on 144,178 places | Same date | 31.5% (27.5 to 34.6) | 0.373 | 25.1% | 2 |
| Camera | 144,178 | Radar, run 1, trained on 144,178 places | Other date | 30.4% (26.6 to 33.6) | 0.367 | 24.3% | 2 |

**Supplementary Table 13. Separately trained models scored against each anchor model.** Models: the sensor of the separately trained models. Mean corr.: mean correlation with the anchor model. Runs: the number of separately trained runs over which the figures are averaged.

Supplementary Table 14 gives every difference between a network and separately trained models that was computed with an interval. Both members of a difference are scored against the same anchor model and on the same resamples. Supplementary Figure 1 draws the scores of the network and of the separately trained models against the same two anchor models for three numbers of training places.

| Network | Separately trained models with which it is compared | Lead of the network in top-10 retrieval, in points (95% interval) |
| :---- | :---- | :---- |
| Radar input, anchor camera, run 1; 11,918 places; same date; standard | Radar models trained on 11,918 places | 15.2 (11.2 to 18.4) |
| Radar input, anchor camera, run 1; 11,918 places; other date; standard | Radar models trained on 11,918 places | 14.9 (10.9 to 17.8) |
| Radar input, anchor camera, run 1; 11,918 places; same date; standard | Radar models trained on 35,755 places | 8.5 (5.8 to 10.8) |
| Radar input, anchor camera, run 1; 35,755 places; same date; standard | Radar models trained on 35,755 places | 22.4 (17.8 to 25.9) |
| Radar input, anchor camera, run 1; 35,755 places; same date; unaltered input pictures | Radar models trained on 35,755 places | 9.4 (6.5 to 11.6) |
| Radar input, anchor camera, run 1; 35,755 places; same date; standard, second training of the network | Radar models trained on 35,755 places | 23.5 (18.9 to 27.2) |
| Radar input, anchor camera, run 1; 35,755 places; same date; standard, third training of the network | Radar models trained on 35,755 places | 23.6 (18.9 to 27.3) |
| Radar input, anchor camera, run 1; 35,755 places; same date; anchor whitened, unaltered input pictures, three times the steps | Radar models trained on 35,755 places | 7.3 (4.7 to 9.2) |
| Radar input, anchor camera, run 1; 35,755 places; same date; anchor whitened, unaltered input pictures | Radar models trained on 35,755 places | 9.0 (6.4 to 10.9) |
| Radar input, anchor camera, run 1; 35,755 places; same date; anchor whitened, three times the steps | Radar models trained on 35,755 places | 16.0 (12.0 to 19.5) |
| Radar input, anchor camera, run 1; 35,755 places; same date; anchor whitened | Radar models trained on 35,755 places | 24.4 (19.7 to 28.3) |
| Radar input, anchor camera, run 1; 11,918 places; other date; standard | Radar models trained on 35,755 places | 9.0 (6.8 to 10.9) |
| Radar input, anchor camera, run 1; 35,755 places; other date; standard | Radar models trained on 35,755 places | 22.1 (18.3 to 24.9) |
| Radar input, anchor camera, run 1; 144,178 places; same date; standard | Radar models trained on 144,178 places | 22.8 (19.4 to 25.4) |
| Radar input, anchor camera, run 1; 144,178 places; other date; standard | Radar models trained on 144,178 places | 22.8 (19.4 to 25.3) |
| Radar input, anchor camera, run 2; 35,755 places; same date; standard | Radar models trained on 35,755 places | 22.6 (18.3 to 25.8) |
| Radar input, anchor camera, run 3; 35,755 places; same date; standard | Radar models trained on 35,755 places | 23.3 (18.5 to 26.9) |
| Camera input, anchor radar, run 1; 11,918 places; same date; standard | Camera models trained on 11,918 places | 16.1 (12.7 to 18.9) |
| Camera input, anchor radar, run 1; 11,918 places; other date; standard | Camera models trained on 11,918 places | 15.1 (11.1 to 18.4) |
| Camera input, anchor radar, run 1; 11,918 places; same date; standard | Camera models trained on 35,755 places | 11.5 (8.4 to 14.4) |
| Camera input, anchor radar, run 1; 35,755 places; same date; standard | Camera models trained on 35,755 places | 26.0 (22.1 to 29.2) |
| Camera input, anchor radar, run 1; 35,755 places; same date; unaltered input pictures | Camera models trained on 35,755 places | 11.6 (8.5 to 14.6) |
| Camera input, anchor radar, run 1; 35,755 places; same date; standard, second training of the network | Camera models trained on 35,755 places | 25.3 (21.2 to 28.7) |
| Camera input, anchor radar, run 1; 35,755 places; same date; standard, third training of the network | Camera models trained on 35,755 places | 24.7 (20.7 to 28.2) |
| Camera input, anchor radar, run 1; 35,755 places; same date; anchor whitened, unaltered input pictures, three times the steps | Camera models trained on 35,755 places | 9.3 (6.1 to 12.5) |
| Camera input, anchor radar, run 1; 35,755 places; same date; anchor whitened, unaltered input pictures | Camera models trained on 35,755 places | 10.5 (7.4 to 13.5) |
| Camera input, anchor radar, run 1; 35,755 places; same date; anchor whitened, three times the steps | Camera models trained on 35,755 places | 20.0 (16.3 to 23.2) |
| Camera input, anchor radar, run 1; 35,755 places; same date; anchor whitened | Camera models trained on 35,755 places | 25.9 (21.8 to 29.3) |
| Camera input, anchor radar, run 1; 11,918 places; other date; standard | Camera models trained on 35,755 places | 10.2 (6.6 to 13.5) |
| Camera input, anchor radar, run 1; 35,755 places; other date; standard | Camera models trained on 35,755 places | 21.5 (17.4 to 24.9) |
| Camera input, anchor radar, run 1; 144,178 places; same date; standard | Camera models trained on 144,178 places | 36.9 (31.3 to 40.9) |
| Camera input, anchor radar, run 1; 144,178 places; other date; standard | Camera models trained on 144,178 places | 34.7 (28.7 to 39.3) |
| Camera input, anchor radar, run 2; 35,755 places; same date; standard | Camera models trained on 35,755 places | 25.2 (21.3 to 28.5) |
| Camera input, anchor radar, run 3; 35,755 places; same date; standard | Camera models trained on 35,755 places | 25.9 (21.6 to 29.5) |
| Radar input, anchor camera, run 1, trained on 144,178 places; 144,178 places; same date; standard | Radar models trained on 144,178 places | 26.7 (21.6 to 30.3) |
| Camera input, anchor radar, run 1, trained on 144,178 places; 144,178 places; same date; standard | Camera models trained on 144,178 places | 29.9 (25.9 to 33.3) |
| The three trainings of the standard network against the camera anchor, run 1, resampled together with the separately trained runs | Radar models trained on 35,755 places | 23.2 (18.4 to 26.9) |
| The three trainings of the standard network against the radar anchor, run 1, resampled together with the separately trained runs | Camera models trained on 35,755 places | 25.3 (21.5 to 28.6) |

**Supplementary Table 14. Lead of each matched-pair network over separately trained models scored against the same anchor model.**

![Supplementary Figure 1](figures/supplementary-figure-1.png)

**Supplementary Figure 1. The matched-pair network and separately trained models against the same anchor models, by number of training places.** The anchor model is run 1 of the good-views model trained on 35,755 places, of the camera (left) or of the radar (right). **a**, Top-10 retrieval, with 95% intervals. **b**, Mean correlation. Both the network and the separately trained models were trained on the number of places shown, while the anchor model was trained on 35,755 places in every case.

### 7. Alignment through training

A copy of every model in the scaling experiments was saved every 1,953 steps and scored. Supplementary Tables 15 to 17 give top-10 retrieval at each of those steps and at the end of training for the six models named in their columns, between the two sensors and between two runs of one sensor. The score file also holds scores at saved steps that are not rows of these tables, among them step 19,531 of the three models trained for longer than that, which gives the comparisons at equal steps in Supplementary Table 19. The standard good-views models on 35,755 places were scored only at step 1,953 and at the end of training (19,531 steps): radar to camera 4.6% and 26.4%, two camera runs 61.6% and 95.5%, two radar runs 93.4% and 98.1%, respectively. Supplementary Figure 2 draws the three tables.

| Step | 3,973 places, 19,531 steps | 11,918 places, 19,531 steps | 35,755 places, 58,593 steps | 35,755 places, half the pairs from two dates | 71,661 places, 39,144 steps | 144,178 places, 78,757 steps |
| :---- | :---- | :---- | :---- | :---- | :---- | :---- |
| 1,953 | 4.8% | 4.3% | 4.0% | 3.2% | 4.3% | 3.9% |
| 3,906 | 8.3% | 9.1% | 9.5% | 6.4% | 9.0% | 8.9% |
| 5,859 | 8.2% | 13.1% | 14.1% | 8.6% | 14.0% | 13.6% |
| 7,812 | 8.0% | 15.8% | 18.5% | 11.4% | 18.9% | 18.7% |
| 9,765 | 7.4% | 18.0% | 20.7% | 14.1% | 21.5% | 21.1% |
| 11,718 | 6.8% | 17.9% | 23.7% | 17.0% | 23.1% | 22.8% |
| 13,671 | 6.9% | 17.6% | 24.4% | 18.4% | 24.2% | 23.7% |
| 15,624 | 6.9% | 17.2% | 25.0% | 19.6% | 26.7% | 26.1% |
| 17,577 | 6.8% | 17.1% | 25.3% | 20.7% | 27.4% | 26.7% |
| 19,530 | 6.8% | 17.0% | 24.9% | 20.8% | 28.4% | 27.2% |
| 21,483 |  |  | 25.7% |  | 28.7% | 27.5% |
| 23,436 |  |  | 25.9% |  | 28.7% | 28.8% |
| 25,389 |  |  | 26.6% |  | 29.2% | 29.3% |
| 27,342 |  |  | 26.1% |  | 29.4% | 30.0% |
| 29,295 |  |  | 25.4% |  | 29.5% | 29.4% |
| 31,248 |  |  | 25.5% |  | 29.8% | 29.5% |
| 33,201 |  |  | 25.5% |  | 30.0% | 30.0% |
| 35,154 |  |  | 25.0% |  | 30.2% | 29.3% |
| 37,107 |  |  | 24.5% |  | 30.1% | 30.0% |
| 39,060 |  |  | 24.5% |  | 30.1% | 30.2% |
| 41,013 |  |  | 24.3% |  |  | 30.4% |
| 42,966 |  |  | 24.0% |  |  | 31.1% |
| 44,919 |  |  | 24.0% |  |  | 31.4% |
| 46,872 |  |  | 23.6% |  |  | 31.0% |
| 48,825 |  |  | 23.5% |  |  | 31.5% |
| 50,778 |  |  | 23.5% |  |  | 31.5% |
| 52,731 |  |  | 23.4% |  |  | 31.8% |
| 54,684 |  |  | 23.3% |  |  | 31.7% |
| 56,637 |  |  | 23.4% |  |  | 32.0% |
| 58,590 |  |  | 23.4% |  |  | 32.0% |
| 60,543 |  |  |  |  |  | 32.2% |
| 62,496 |  |  |  |  |  | 32.2% |
| 64,449 |  |  |  |  |  | 32.4% |
| 66,402 |  |  |  |  |  | 32.1% |
| 68,355 |  |  |  |  |  | 32.5% |
| 70,308 |  |  |  |  |  | 32.5% |
| 72,261 |  |  |  |  |  | 32.3% |
| 74,214 |  |  |  |  |  | 32.4% |
| 76,167 |  |  |  |  |  | 32.4% |
| 78,120 |  |  |  |  |  | 32.4% |
| End of training | 6.8% | 17.0% | 23.4% | 20.8% | 30.2% | 32.4% |

**Supplementary Table 15. Top-10 retrieval from radar to camera at every 1,953 steps of training and at its end.** Good views, LeJEPA objective. The mean over nine pairings of runs for the two smallest sets and over four pairings for the others. An empty cell is a step beyond the end of that model's training.

| Step | 3,973 places, 19,531 steps | 11,918 places, 19,531 steps | 35,755 places, 58,593 steps | 35,755 places, half the pairs from two dates | 71,661 places, 39,144 steps | 144,178 places, 78,757 steps |
| :---- | :---- | :---- | :---- | :---- | :---- | :---- |
| 1,953 | 66.5% | 66.7% | 61.2% | 84.9% | 62.0% | 64.7% |
| 3,906 | 78.9% | 79.9% | 79.0% | 90.1% | 77.7% | 81.2% |
| 5,859 | 74.5% | 84.1% | 78.8% | 88.1% | 82.7% | 79.0% |
| 7,812 | 68.3% | 86.5% | 86.3% | 94.8% | 87.9% | 85.2% |
| 9,765 | 67.0% | 89.2% | 86.4% | 96.5% | 90.9% | 87.4% |
| 11,718 | 67.5% | 91.7% | 85.9% | 94.0% | 88.0% | 87.8% |
| 13,671 | 66.3% | 89.5% | 90.3% | 98.0% | 88.5% | 89.0% |
| 15,624 | 69.9% | 89.9% | 91.0% | 98.1% | 91.3% | 90.6% |
| 17,577 | 71.3% | 92.9% | 90.8% | 99.1% | 90.4% | 89.8% |
| 19,530 | 73.1% | 93.0% | 92.0% | 99.4% | 90.3% | 89.4% |
| 21,483 |  |  | 91.1% |  | 93.7% | 91.0% |
| 23,436 |  |  | 88.6% |  | 90.9% | 91.4% |
| 25,389 |  |  | 92.7% |  | 93.1% | 91.1% |
| 27,342 |  |  | 93.5% |  | 96.3% | 90.9% |
| 29,295 |  |  | 92.5% |  | 95.9% | 93.0% |
| 31,248 |  |  | 91.4% |  | 94.1% | 91.2% |
| 33,201 |  |  | 92.3% |  | 94.2% | 91.4% |
| 35,154 |  |  | 94.1% |  | 97.0% | 92.6% |
| 37,107 |  |  | 95.0% |  | 97.5% | 93.3% |
| 39,060 |  |  | 94.3% |  | 97.8% | 94.3% |
| 41,013 |  |  | 92.4% |  |  | 93.3% |
| 42,966 |  |  | 96.2% |  |  | 95.0% |
| 44,919 |  |  | 95.2% |  |  | 94.7% |
| 46,872 |  |  | 93.9% |  |  | 93.4% |
| 48,825 |  |  | 96.5% |  |  | 94.9% |
| 50,778 |  |  | 96.5% |  |  | 95.3% |
| 52,731 |  |  | 97.1% |  |  | 95.6% |
| 54,684 |  |  | 97.2% |  |  | 96.7% |
| 56,637 |  |  | 97.4% |  |  | 95.5% |
| 58,590 |  |  | 97.4% |  |  | 96.4% |
| 60,543 |  |  |  |  |  | 95.9% |
| 62,496 |  |  |  |  |  | 96.6% |
| 64,449 |  |  |  |  |  | 95.8% |
| 66,402 |  |  |  |  |  | 97.4% |
| 68,355 |  |  |  |  |  | 97.3% |
| 70,308 |  |  |  |  |  | 97.1% |
| 72,261 |  |  |  |  |  | 97.6% |
| 74,214 |  |  |  |  |  | 97.7% |
| 76,167 |  |  |  |  |  | 97.7% |
| 78,120 |  |  |  |  |  | 97.9% |
| End of training | 73.3% | 93.1% | 97.4% | 99.5% | 97.6% | 97.9% |

**Supplementary Table 16. Top-10 retrieval between two runs of the camera model at every 1,953 steps of training and at its end.** Good views, LeJEPA objective. The mean over the three pairs of runs for the two smallest sets and the single pair for the others. An empty cell is a step beyond the end of that model's training.

| Step | 3,973 places, 19,531 steps | 11,918 places, 19,531 steps | 35,755 places, 58,593 steps | 35,755 places, half the pairs from two dates | 71,661 places, 39,144 steps | 144,178 places, 78,757 steps |
| :---- | :---- | :---- | :---- | :---- | :---- | :---- |
| 1,953 | 93.3% | 95.3% | 92.5% | 94.2% | 93.6% | 91.1% |
| 3,906 | 94.5% | 95.3% | 95.7% | 96.3% | 96.1% | 95.8% |
| 5,859 | 92.0% | 95.4% | 94.2% | 96.5% | 97.2% | 95.6% |
| 7,812 | 87.7% | 94.7% | 94.7% | 97.1% | 95.8% | 94.4% |
| 9,765 | 89.6% | 95.3% | 92.5% | 98.3% | 92.7% | 95.6% |
| 11,718 | 89.3% | 95.2% | 95.6% | 97.4% | 94.0% | 91.1% |
| 13,671 | 89.4% | 96.1% | 95.2% | 99.2% | 94.9% | 96.1% |
| 15,624 | 89.8% | 97.2% | 95.2% | 99.3% | 96.0% | 91.2% |
| 17,577 | 90.9% | 98.0% | 96.0% | 99.8% | 96.5% | 94.2% |
| 19,530 | 91.0% | 98.3% | 90.8% | 99.8% | 97.0% | 94.2% |
| 21,483 |  |  | 95.0% |  | 95.5% | 95.1% |
| 23,436 |  |  | 93.9% |  | 97.0% | 95.1% |
| 25,389 |  |  | 94.1% |  | 95.2% | 93.1% |
| 27,342 |  |  | 93.4% |  | 96.3% | 94.1% |
| 29,295 |  |  | 93.7% |  | 98.2% | 94.8% |
| 31,248 |  |  | 96.1% |  | 97.5% | 96.7% |
| 33,201 |  |  | 96.9% |  | 98.2% | 93.6% |
| 35,154 |  |  | 94.2% |  | 98.9% | 94.4% |
| 37,107 |  |  | 95.1% |  | 99.0% | 92.5% |
| 39,060 |  |  | 96.9% |  | 99.2% | 96.8% |
| 41,013 |  |  | 97.0% |  |  | 96.0% |
| 42,966 |  |  | 95.9% |  |  | 95.9% |
| 44,919 |  |  | 97.6% |  |  | 95.2% |
| 46,872 |  |  | 97.0% |  |  | 96.1% |
| 48,825 |  |  | 97.4% |  |  | 93.4% |
| 50,778 |  |  | 98.2% |  |  | 95.3% |
| 52,731 |  |  | 98.4% |  |  | 95.8% |
| 54,684 |  |  | 98.5% |  |  | 98.3% |
| 56,637 |  |  | 98.8% |  |  | 96.2% |
| 58,590 |  |  | 98.5% |  |  | 97.5% |
| 60,543 |  |  |  |  |  | 97.2% |
| 62,496 |  |  |  |  |  | 97.8% |
| 64,449 |  |  |  |  |  | 97.1% |
| 66,402 |  |  |  |  |  | 98.6% |
| 68,355 |  |  |  |  |  | 98.8% |
| 70,308 |  |  |  |  |  | 98.7% |
| 72,261 |  |  |  |  |  | 98.8% |
| 74,214 |  |  |  |  |  | 99.1% |
| 76,167 |  |  |  |  |  | 99.0% |
| 78,120 |  |  |  |  |  | 99.0% |
| End of training | 90.9% | 98.3% | 98.6% | 99.8% | 99.1% | 99.0% |

**Supplementary Table 17. Top-10 retrieval between two runs of the radar model at every 1,953 steps of training and at its end.** Good views, LeJEPA objective. The mean over the three pairs of runs for the two smallest sets and the single pair for the others. An empty cell is a step beyond the end of that model's training.

![Supplementary Figure 2](figures/supplementary-figure-2.png)

**Supplementary Figure 2. Alignment through training, for six training sets.** **a**, Top-10 retrieval from radar to camera. **b**, Top-10 retrieval between two runs of the camera model. **c**, Top-10 retrieval between two runs of the radar model. Each line is one training set and is drawn against the number of training steps. Alignment between two runs of one sensor continues to rise to the end of training, while alignment between the sensors peaks or levels off earlier.

### 8. Every interval on alignment between separately trained models

Supplementary Tables 18 and 19 give every level and every difference in top-10 retrieval for which an interval was computed, for separately trained models, and Supplementary Table 20 gives the intervals on the mean correlation. A difference whose interval includes zero is not resolved by these data.

| Quantity (top-10 retrieval, radar to camera) | Value | 95% interval |
| :---- | :---- | :---- |
| Untrained models | 0.6% | 0.5 to 0.7 |
| One date, no spatial change | 0.5% | 0.4 to 0.6 |
| Bad views | 3.3% | 2.5 to 4.4 |
| Two dates, no spatial change | 14.0% | 10.0 to 17.0 |
| Good views | 26.4% | 21.9 to 30.1 |
| Good views, whitened objective | 26.9% | 22.1 to 30.7 |
| 3,973 places, 19,531 steps | 6.8% | 5.7 to 8.1 |
| 11,918 places, 19,531 steps | 17.0% | 14.1 to 19.5 |
| 35,755 places, three times the steps | 23.4% | 20.0 to 26.0 |
| 71,661 places | 30.2% | 25.7 to 33.8 |
| 144,178 places | 32.4% | 28.0 to 35.9 |
| 3,973 places, about 140 passes | 4.0% | 3.2 to 4.8 |
| 11,918 places, about 140 passes | 11.4% | 9.5 to 13.1 |

**Supplementary Table 18. Levels of alignment between separately trained radar and camera models, with intervals.** Good views and the LeJEPA objective on 35,755 places unless the row says otherwise.

| Difference in top-10 retrieval, radar to camera | Points | 95% interval |
| :---- | :---- | :---- |
| Good views minus bad views | 23.0 | 18.2 to 26.9 |
| Good views minus two dates with no spatial change | 12.4 | 10.5 to 14.5 |
| Good views: whitened objective minus LeJEPA | 0.5 | ‑1.1 to 2.5 |
| 11,918 places minus 3,973, both at 19,531 steps | 10.2 | 8.0 to 12.0 |
| 35,755 places minus 11,918, both at 19,531 steps | 9.4 | 7.3 to 11.4 |
| 71,661 places minus 35,755 | 3.9 | 2.3 to 5.3 |
| 144,178 places minus 71,661 | 2.1 | 1.0 to 3.4 |
| 144,178 places minus 35,755 | 6.0 | 4.1 to 7.8 |
| Three times the steps minus one, 35,755 places | ‑2.9 | ‑4.9 to ‑1.2 |
| 144,178 places minus 35,755, both at 19,531 steps | 0.8 | ‑1.0 to 2.6 |
| 71,661 places minus 35,755, both at 19,531 steps | 2.0 | 0.7 to 3.4 |
| 144,178 places at 58,590 steps minus 35,755 at 58,593 | 8.6 | 7.0 to 10.1 |
| 11,918 places minus 3,973, both at 140 passes | 7.4 | 5.9 to 8.8 |
| 35,755 places minus 11,918, both at 140 passes | 15.0 | 12.0 to 17.6 |

**Supplementary Table 19. Differences in alignment between conditions, with intervals.** Each difference is the first condition minus the second, both scored on the same resamples.

| Quantity (mean correlation) | Value | 95% interval |
| :---- | :---- | :---- |
| Good views, radar against camera | 0.309 | 0.286 to 0.325 |
| Good views: whitened objective minus LeJEPA | 0.039 | 0.034 to 0.043 |
| Three times the steps minus the standard length, matching runs | 0.010 | 0.005 to 0.016 |
| Network minus separately trained models, camera anchor | 0.206 | 0.183 to 0.220 |
| Network minus separately trained models, radar anchor | 0.207 | 0.195 to 0.218 |
| Network with whitened anchor minus separately trained models, camera anchor | 0.213 | 0.189 to 0.228 |
| Network with whitened anchor minus separately trained models, radar anchor | 0.214 | 0.202 to 0.225 |
| All 144,178 places: network minus separately trained models, camera anchor | 0.257 | 0.231 to 0.272 |
| All 144,178 places: network minus separately trained models, radar anchor | 0.249 | 0.235 to 0.264 |

**Supplementary Table 20. Intervals on the mean correlation.** These intervals resample the blocks of test places with every fitted model and every fitted direction held fixed.

### 9. Shared directions

A shared direction is one of the 128 canonical directions, fitted on the tuning places, whose correlation on the test places exceeds 0.5. Supplementary Table 21 gives the number of shared directions for every comparison in which it was counted. For the two smallest training sets it gives the count at about 140 passes, the length used for the five sizes in section 3.4 of the main paper, and the count for the longer runs of 19,531 steps. Supplementary Table 22 gives the overlap between sets of shared directions, which is the basis of section 3.5 of the main paper.

| Models compared | Shared directions, mean | Smallest and largest | Pairings |
| :---- | :---- | :---- | :---- |
| Radar against camera, 3,973 places (about 140 passes) | 7.4 |  |  |
| Radar against camera, 11,918 places (about 140 passes) | 16.0 |  |  |
| Radar against camera, 35,755 places | 34.7 |  |  |
| Radar against camera, 71,661 places | 40.2 |  |  |
| Radar against camera, 144,178 places | 47.5 |  |  |
| Radar against camera, 35,755 places, three times the steps | 34.8 |  |  |
| Radar against camera, 35,755 places, half the pairs from two dates | 29.2 |  |  |
| Radar against camera, 3,973 places, 19,531 steps | 9.1 |  |  |
| Radar against camera, 11,918 places, 19,531 steps | 20.7 |  |  |
| Radar against camera, LeJEPA objective, 35,755 places | 34.7 | 34 and 36 | 9 |
| Radar against camera, whitened objective, 35,755 places | 40.3 | 38 and 42 | 9 |
| Camera model against the camera model of a different design (vision transformer), whitened objective | 41.4 | 40 and 43 | 9 |

**Supplementary Table 21. Number of shared directions.** Of 128. Good views unless stated. An empty cell means that only the mean was recorded.

| Reference model | First partner (directions it shares with the reference) | Second partner (directions it shares with the reference) | Overlap of the two sets | Expected by chance | If one set contained the other |
| :---- | :---- | :---- | :---- | :---- | :---- |
| Camera model, whitened objective, run 1 | Radar model, whitened objective, run 1 (38) | Radar model, LeJEPA objective, run 1 (37) | 33.2 | 11.0 | 37 |
| Camera model, whitened objective, run 1 | Radar model, whitened objective, run 1 (38) | Camera model of the vision transformer design, run 1 (40) | 21.2 | 11.9 | 38 |
| Camera model, whitened objective, run 1 | Radar model, whitened objective, run 1 (38) | Camera model, whitened objective, run 2 (125) | 37.8 | 37.1 | 38 |
| Camera model, whitened objective, run 1 | Radar model, LeJEPA objective, run 1 (37) | Camera model of the vision transformer design, run 1 (40) | 20.5 | 11.6 | 37 |
| Camera model, whitened objective, run 1 | Radar model, LeJEPA objective, run 1 (37) | Camera model, whitened objective, run 2 (125) | 36.9 | 36.1 | 37 |
| Camera model, whitened objective, run 1 | Camera model of the vision transformer design, run 1 (40) | Camera model, whitened objective, run 2 (125) | 39.8 | 39.1 | 40 |
| Radar model, whitened objective, run 1 | Camera model, whitened objective, run 1 (38) | Camera model of the vision transformer design, run 1 (17) | 15.9 | 5.0 | 17 |
| Radar model, whitened objective, run 1 | Camera model, whitened objective, run 1 (38) | Radar model, LeJEPA objective, run 1 (109) | 36.0 | 32.4 | 38 |
| Radar model, whitened objective, run 1 | Camera model, whitened objective, run 1 (38) | Radar model, whitened objective, run 2 (125) | 37.8 | 37.1 | 38 |
| Radar model, whitened objective, run 1 | Camera model of the vision transformer design, run 1 (17) | Radar model, LeJEPA objective, run 1 (109) | 16.5 | 14.5 | 17 |
| Radar model, whitened objective, run 1 | Camera model of the vision transformer design, run 1 (17) | Radar model, whitened objective, run 2 (125) | 16.9 | 16.6 | 17 |
| Radar model, whitened objective, run 1 | Radar model, LeJEPA objective, run 1 (109) | Radar model, whitened objective, run 2 (125) | 107.7 | 106.4 | 109 |

**Supplementary Table 22. Overlap between the sets of directions that a reference model shares with two other models.** The overlap is the sum of squared cosines between the two sets of directions. It would equal the smaller of the two numbers of directions if one set contained the other.

### 10. Further checks of how the figures are computed

Supplementary Table 23 describes the test places and the scoring. Supplementary Tables 24 to 27 give the four checks of section 2.7 of the main paper that concern how a figure is computed: the weight given to each region, the number of matched places on which the rotation is fitted, an unrestricted linear map in place of the rotation, and retrieval among ten candidates within 25 km.

| Quantity | Value |
| :---- | :---- |
| Blocks of 5 degrees that hold the test places | 48 |
| Test places in the smallest and in the largest block | 1 and 1,565 |
| Median number of test places in a block | 77 |
| Share of all test places held by the five largest blocks | 45% |
| Number of equal blocks that would give the same weighting | 16.1 |
| Days between the radar and camera pictures of the date scored: median | 3.7 |
| Share of test places for which that gap exceeds one day | 82% |
| Largest such gap, in days | 14.8 |
| Retrievals computed on the satellite data | 4,914 |
| Test places ranked in those retrievals, counting each retrieval | 16,972,956 |
| Of those, places whose score was exactly tied with another place | 0 |

**Supplementary Table 23. The test places and the scoring.**

| Difference in top-10 retrieval | The two levels, places equal | Their difference | The two levels, blocks equal | Their difference | Range with one block left out | Blocks where the first exceeds the second | The same, in blocks of 50 or more places |
| :---- | :---- | :---- | :---- | :---- | :---- | :---- | :---- |
| Good views minus bad views | 26.4% and 3.3% | 23.0 | 18.6% and 3.1% | 15.5 | 21.5 to 23.5 | 43 of 48 | 28 of 28 |
| Network minus separately trained models, camera anchor | 48.6% and 26.2% | 22.4 | 35.0% and 18.4% | 16.6 | 20.7 to 23.0 | 41 of 48 | 28 of 28 |
| Network minus separately trained models, radar anchor | 52.2% and 26.3% | 26.0 | 43.1% and 18.6% | 24.5 | 25.0 to 27.1 | 44 of 48 | 28 of 28 |
| 144,178 places: network minus separately trained models, camera anchor | 59.4% and 32.7% | 26.7 | 44.6% and 25.5% | 19.0 | 25.0 to 27.7 | 40 of 48 | 28 of 28 |
| 144,178 places: network minus separately trained models, radar anchor | 61.4% and 31.5% | 29.9 | 52.3% and 23.4% | 28.9 | 29.2 to 31.0 | 44 of 48 | 28 of 28 |

**Supplementary Table 24. Dependence of the main differences on the weight given to each region.** Differences are in percentage points. Places equal: every test place has the same weight, as elsewhere in the paper. Blocks equal: each of the 48 blocks has the same weight. The range with one block left out uses equal weight for places.

| Models | Rotation fitted on 250 places | On 1,000 places (the standard) | On 4,040 places |
| :---- | :---- | :---- | :---- |
| Bad views, radar to camera | 2.3% | 3.3% | 4.7% |
| Good views, radar to camera | 14.1% | 26.4% | 32.6% |
| Two dates, window moved by up to 16 pixels, radar to camera | 14.5% | 28.3% | 35.3% |
| Good views on 144,178 places, radar to camera | 19.1% | 32.4% | 38.1% |
| Separately trained radar models against the camera anchor | 13.5% | 26.2% | 32.3% |
| Network against the camera anchor | 32.5% | 48.6% | 51.5% |
| Separately trained camera models against the radar anchor | 14.5% | 26.3% | 32.0% |
| Network against the radar anchor | 38.3% | 52.2% | 53.6% |

**Supplementary Table 25. Dependence of top-10 retrieval on the number of matched tuning places used to fit the rotation.**

| Models scored | Top-10 through a linear map | Share of the anchor's variance reproduced |
| :---- | :---- | :---- |
| Separately trained radar models against the camera anchor | 33.9% | 13% |
| Network against the camera anchor | 51.8% | 28% |
| Separately trained camera models against the radar anchor | 34.0% | 15% |
| Network against the radar anchor | 53.2% | 30% |

**Supplementary Table 26. Scores through an unrestricted linear map in place of whitening and a rotation.** The map, with an intercept, is fitted on the 4,040 tuning places.

| Models | Camera picture of the same place ranked first of ten |
| :---- | :---- |
| Bad views, radar to camera | 17.9% |
| Two dates with no spatial change, radar to camera | 46.0% |
| Good views, radar to camera | 57.8% |
| Separately trained radar models against the camera anchor | 57.6% |
| Network against the camera anchor | 68.8% |

**Supplementary Table 27. Retrieval among each place and its nine nearest places, all within 25 km of it.** Each place with its nine nearest test places, for the 2,743 places in 21 blocks whose nine nearest all lie within 25 km. The score expected by chance is 10%.

### 11. Places that had played no part in the study

The fifth check of the main paper (section 2.7) scored the trained models once on places that had not been used at any earlier stage of the study. Supplementary Table 28 describes those places, and Supplementary Tables 29 and 30 give every figure computed on them. Because retrieval among 276 candidates is easier than among 3,454 (random ranking gives 3.6% and 0.29% respectively), each figure is compared with the same measure on 200 random draws of 276 of the study's test places.

| Quantity | Value |
| :---- | :---- |
| Places of the dataset's validation split at least 25 km from every place of a training block | 283 |
| Of those, places with two usable dates, which are the places scored | 276 |
| Blocks of 5 degrees that hold them | 73 |
| Places in the largest block | 39 |
| Distance to the nearest training place: smallest, in km | 25.0 |
| Distance to the nearest training place: median, in km | 102 |
| Places in a block that our split assigns to tuning | 131 |
| Places in a block that our split assigns to testing | 108 |
| Places in a block that our split assigns to training | 27 |
| Places in a buffer of our split | 10 |
| Places within 25 km of a tuning place | 121 |
| Places within 25 km of a test place | 111 |
| Places more than 100 km from every tuning and test place | 25 |
| Top-10 retrieval expected by chance among these places | 3.6% |

**Supplementary Table 28. The unused places.**

| Models | Unused places: ranked first | Unused places: top-10 (95% interval) | The 155 unused places at least 25 km from every tuning place, ranked among those 155 only: top-10 (6.5% by chance) | Draws of the study's test places: top-10 (range of 95% of draws) | Mean corr. on the unused places |
| :---- | :---- | :---- | :---- | :---- | :---- |
| Bad views, radar to camera | 3.7% | 20.8% (14.0 to 29.5) | 30.5% | 19.4% (15.7 to 23.4) | 0.094 |
| Good views, radar to camera | 25.8% | 66.4% (56.8 to 73.6) | 75.2% | 64.8% (60.7 to 69.0) | 0.310 |
| Separately trained radar models against the camera anchor | 25.4% | 66.4% (56.7 to 73.8) | 75.1% | 65.1% (60.3 to 69.9) | 0.314 |
| Network against the camera anchor | 48.2% | 86.2% (80.6 to 90.5) | 89.0% | 80.8% (76.1 to 85.5) | 0.506 |
| Separately trained camera models against the radar anchor | 24.8% | 66.7% (57.1 to 73.9) | 75.7% | 64.8% (60.6 to 69.6) | 0.307 |
| Network against the radar anchor | 46.4% | 84.1% (78.1 to 89.2) | 90.3% | 80.7% (75.4 to 85.9) | 0.481 |
| 144,178 places: good views, radar to camera | 36.4% | 79.1% (72.7 to 84.3) | 84.5% | 71.8% (67.1 to 76.5) | 0.378 |
| 144,178 places: separately trained radar models against the camera anchor | 36.6% | 80.1% (73.3 to 85.7) | 84.2% | 71.8% (67.2 to 76.8) | 0.381 |
| 144,178 places: network against the camera anchor | 59.8% | 89.9% (84.8 to 93.5) | 93.5% | 86.4% (82.2 to 91.0) | 0.617 |
| 144,178 places: separately trained camera models against the radar anchor | 36.1% | 77.2% (71.5 to 81.8) | 82.6% | 71.5% (66.5 to 76.3) | 0.380 |
| 144,178 places: network against the radar anchor | 57.2% | 86.6% (80.2 to 91.9) | 89.0% | 86.0% (82.2 to 90.2) | 0.585 |

**Supplementary Table 29. Scores on the unused places.** The whitening and the rotation are those fitted on the study's tuning places. Intervals on the unused places resample their own blocks and the training runs. The fourth column ranks each place among the 155 places only, so the score expected by chance is 6.5%, against 3.6% among all 276, and its figures cannot be compared directly with those of the third column.

| Difference in top-10 retrieval, in points | On the unused places (95% interval) | On draws of the study's test places (range of 95% of draws) |
| :---- | :---- | :---- |
| Good views minus bad views | 45.7 (33.1 to 56.4) | 45.4 (40.3 to 50.8) |
| Network minus separately trained models, camera anchor | 19.8 (13.9 to 27.2) | 15.8 (11.4 to 20.3) |
| Network minus separately trained models, radar anchor | 17.4 (12.5 to 24.4) | 15.9 (10.9 to 21.0) |
| 144,178 places: network minus separately trained models, camera anchor | 9.8 (4.9 to 15.3) | 14.6 (10.3 to 19.0) |
| 144,178 places: network minus separately trained models, radar anchor | 9.4 (3.9 to 16.0) | 14.5 (10.3 to 19.0) |

**Supplementary Table 30. Differences on the unused places.**

### 12. The toy world in full

The figures of this section are those of the result files of the toy world, which were computed on a graphics processor. The computations at 6,000 steps for the convolutional design with 16 outputs were repeated on a CPU: the rows for 6,000 steps of Supplementary Table 35 and the rows for the two anchors of 6,000 steps of Supplementary Table 34. For the whitened objective the repeat reproduced every figure to within 0.0005 and 0.3 points of retrieval. For the LeJEPA objective it gave different digits: 0.572 and 0.583 for the left model against the exact solution (0.563 and 0.593 in the result files); 73.8% and 0.646 between two runs of the left model (78.3% and 0.666); 44.4% and 0.520 between the left and right models (38.0% and 0.498); an exact ceiling of 0.963 in canonical correlation and 0.930 in share for the right-view anchor (0.966 and 0.935); and, for the six matched-pair networks against that anchor, canonical correlations of 0.879 to 0.923, shares of 0.778 to 0.851 and retrieval of 98.6% to 99.8% (0.884 to 0.930, 0.786 to 0.864 and 99.4% to 100.0%). All twelve networks of the repeat fell below their exact ceilings in canonical correlation and in share. The LeJEPA objective draws random directions at every step, and the library used for training (PyTorch) draws different random numbers on a CPU and on a graphics processor from the same seed, so the two computations used different directions; the whitened objective draws none. The other computations of this section were not repeated on the CPU.

Supplementary Table 31 gives the correlations between the two views of a training pair along the best directions of the exact solution, in order. A model with k outputs takes the k best directions after the constant one. The solution is unique where the correlation drops between the k-th direction and the next, which happens after 9 and after 16 directions, and is not unique inside a group of equal values. Each view has 2,584 distinct pictures for the 6,561 states.

| Correlation | Number of directions, left view | Number of directions, right view |
| :---- | :---- | :---- |
| 1.00 (the constant direction) | 1 | 1 |
| 0.70 | 9 | 9 |
| 0.63 | 7 | 7 |
| 0.49 (first 40 directions only; this group continues) | 23 | 23 |

**Supplementary Table 31. The exact solution of the toy world: correlations along its best directions.** The first 40 directions of each view.

Supplementary Table 32 gives, for every model trained on the left view, how closely it matches the exact best solution of the whitened objective for its view.

| Objective | Outputs | Design | Steps | Run | Mean canonical correlation with the exact solution | Directions above 0.9 |
| :---- | :---- | :---- | :---- | :---- | :---- | :---- |
| Whitened | 16 | Convolutional | 6,000 | 1 | 1.000 | 16 of 16 |
| Whitened | 16 | Convolutional | 6,000 | 2 | 1.000 | 16 of 16 |
| Whitened | 16 | Transformer | 6,000 | 1 | 1.000 | 16 of 16 |
| Whitened | 16 | Transformer | 6,000 | 2 | 1.000 | 16 of 16 |
| Whitened | 16 | Convolutional, shuffled pictures | 6,000 | 1 | 1.000 | 16 of 16 |
| Whitened | 16 | Convolutional, shuffled pictures | 6,000 | 2 | 1.000 | 16 of 16 |
| Whitened | 15 | Convolutional | 6,000 | 1 | 0.988 | 14 of 15 |
| Whitened | 15 | Convolutional | 6,000 | 2 | 0.944 | 14 of 15 |
| Whitened | 15 | Transformer | 6,000 | 1 | 0.971 | 14 of 15 |
| Whitened | 15 | Transformer | 6,000 | 2 | 0.944 | 14 of 15 |
| Whitened | 15 | Convolutional, shuffled pictures | 6,000 | 1 | 0.959 | 14 of 15 |
| Whitened | 15 | Convolutional, shuffled pictures | 6,000 | 2 | 0.955 | 14 of 15 |
| LeJEPA | 16 | Convolutional | 6,000 | 1 | 0.563 | 4 of 16 |
| LeJEPA | 16 | Convolutional | 6,000 | 2 | 0.593 | 5 of 16 |
| LeJEPA | 16 | Transformer | 6,000 | 1 | 0.249 | 1 of 16 |
| LeJEPA | 16 | Transformer | 6,000 | 2 | 0.327 | 1 of 16 |
| LeJEPA | 16 | Convolutional, shuffled pictures | 6,000 | 1 | 0.581 | 4 of 16 |
| LeJEPA | 16 | Convolutional, shuffled pictures | 6,000 | 2 | 0.585 | 4 of 16 |
| LeJEPA | 15 | Convolutional | 6,000 | 1 | 0.605 | 4 of 15 |
| LeJEPA | 15 | Convolutional | 6,000 | 2 | 0.597 | 4 of 15 |
| LeJEPA | 15 | Transformer | 6,000 | 1 | 0.300 | 1 of 15 |
| LeJEPA | 15 | Transformer | 6,000 | 2 | 0.303 | 0 of 15 |
| LeJEPA | 15 | Convolutional, shuffled pictures | 6,000 | 1 | 0.596 | 5 of 15 |
| LeJEPA | 15 | Convolutional, shuffled pictures | 6,000 | 2 | 0.590 | 4 of 15 |
| LeJEPA | 16 | Convolutional | 24,000 | 1 | 0.862 |  |
| LeJEPA | 16 | Convolutional | 24,000 | 2 | 0.883 |  |
| LeJEPA | 16 | Convolutional | 96,000 | 1 | 0.897 |  |
| LeJEPA | 16 | Convolutional | 96,000 | 2 | 0.898 |  |
| LeJEPA | 16 | Transformer | 96,000 | 1 | 0.877 |  |
| LeJEPA | 16 | Convolutional, shuffled pictures | 96,000 | 1 | 0.897 |  |

**Supplementary Table 32. Every model of the toy world against the exact solution.** Left view. An empty cell means that the count was not recorded.

Supplementary Table 33 gives the alignment between models of the same and of different designs, all trained on the left view. With the whitened objective and 16 outputs, retrieval between designs is 100.0%. With LeJEPA at 6,000 steps and 16 outputs, retrieval between the transformer design and either convolutional design is 3.4 to 9.1%, and at 96,000 steps retrieval between pairs of designs is 91.5 to 96.4%.

| Objective | Outputs | Steps | The two designs compared | Mean canonical correlation (range over pairs of runs) | Top-10 retrieval (range over pairs of runs) |
| :---- | :---- | :---- | :---- | :---- | :---- |
| Whitened | 16 | 6,000 | Two runs of the convolutional design | 1.000 | 100.0% |
| Whitened | 16 | 6,000 | Convolutional and transformer | 0.999 to 1.000 | 100.0% to 100.0% |
| Whitened | 16 | 6,000 | Convolutional and convolutional, shuffled pictures | 1.000 to 1.000 | 100.0% to 100.0% |
| Whitened | 16 | 6,000 | Two runs of the transformer design | 1.000 | 100.0% |
| Whitened | 16 | 6,000 | Transformer and convolutional, shuffled pictures | 0.999 to 1.000 | 100.0% to 100.0% |
| Whitened | 16 | 6,000 | Two runs of the convolutional, shuffled pictures design | 1.000 | 100.0% |
| Whitened | 15 | 6,000 | Two runs of the convolutional design | 0.964 | 99.9% |
| Whitened | 15 | 6,000 | Convolutional and transformer | 0.933 to 0.986 | 99.6% to 100.0% |
| Whitened | 15 | 6,000 | Convolutional and convolutional, shuffled pictures | 0.935 to 0.950 | 97.5% to 99.3% |
| Whitened | 15 | 6,000 | Two runs of the transformer design | 0.960 | 99.7% |
| Whitened | 15 | 6,000 | Transformer and convolutional, shuffled pictures | 0.936 to 0.971 | 96.8% to 100.0% |
| Whitened | 15 | 6,000 | Two runs of the convolutional, shuffled pictures design | 0.996 | 100.0% |
| LeJEPA | 16 | 6,000 | Two runs of the convolutional design | 0.666 | 78.3% |
| LeJEPA | 16 | 6,000 | Convolutional and transformer | 0.201 to 0.258 | 3.4% to 8.4% |
| LeJEPA | 16 | 6,000 | Convolutional and convolutional, shuffled pictures | 0.613 to 0.645 | 66.3% to 73.1% |
| LeJEPA | 16 | 6,000 | Two runs of the transformer design | 0.516 | 27.6% |
| LeJEPA | 16 | 6,000 | Transformer and convolutional, shuffled pictures | 0.198 to 0.275 | 4.1% to 9.1% |
| LeJEPA | 16 | 6,000 | Two runs of the convolutional, shuffled pictures design | 0.681 | 80.0% |
| LeJEPA | 15 | 6,000 | Two runs of the convolutional design | 0.665 | 72.8% |
| LeJEPA | 15 | 6,000 | Convolutional and transformer | 0.240 to 0.260 | 5.3% to 6.6% |
| LeJEPA | 15 | 6,000 | Convolutional and convolutional, shuffled pictures | 0.623 to 0.680 | 64.4% to 76.5% |
| LeJEPA | 15 | 6,000 | Two runs of the transformer design | 0.458 | 21.5% |
| LeJEPA | 15 | 6,000 | Transformer and convolutional, shuffled pictures | 0.244 to 0.258 | 6.0% to 7.1% |
| LeJEPA | 15 | 6,000 | Two runs of the convolutional, shuffled pictures design | 0.639 | 67.9% |
| LeJEPA | 16 | 96,000 | Convolutional and transformer | 0.776 | 92.9% |
| LeJEPA | 16 | 96,000 | Convolutional and convolutional, shuffled pictures | 0.833 | 96.4% |
| LeJEPA | 16 | 96,000 | Transformer and convolutional, shuffled pictures | 0.782 | 91.5% |

**Supplementary Table 33. Alignment between models of the toy world, by design.**

Supplementary Table 34 gives, for each of four right-view anchor models, the exact ceiling and the score of each of the six matched-pair networks trained to estimate it. In all 24 cases the network's score is below the exact ceiling in canonical correlation and in share. The exact canonical correlation is computed over all 6,561 states and each network's on the 1,000 test states; the share and the retrieval are computed on the test states for both.

| Right-view anchor model | How the ceiling was obtained | Canonical correlation | Share | Top-10 retrieval |
| :---- | :---- | :---- | :---- | :---- |
| Whitened objective, 6,000 steps | Exact, from the table of pictures | 0.920 | 0.855 | 100.0% |
| Whitened objective, 6,000 steps | Matched-pair network trained on 500 states, run 1 | 0.832 | 0.725 | 88.7% |
| Whitened objective, 6,000 steps | Matched-pair network trained on 500 states, run 2 | 0.835 | 0.728 | 89.8% |
| Whitened objective, 6,000 steps | Matched-pair network trained on 1,500 states, run 1 | 0.835 | 0.728 | 87.1% |
| Whitened objective, 6,000 steps | Matched-pair network trained on 1,500 states, run 2 | 0.834 | 0.725 | 86.7% |
| Whitened objective, 6,000 steps | Matched-pair network trained on 4,040 states, run 1 | 0.824 | 0.679 | 89.1% |
| Whitened objective, 6,000 steps | Matched-pair network trained on 4,040 states, run 2 | 0.823 | 0.677 | 89.1% |
| LeJEPA objective, 6,000 steps | Exact, from the table of pictures | 0.966 | 0.935 | 100.0% |
| LeJEPA objective, 6,000 steps | Matched-pair network trained on 500 states, run 1 | 0.886 | 0.790 | 99.4% |
| LeJEPA objective, 6,000 steps | Matched-pair network trained on 500 states, run 2 | 0.884 | 0.786 | 99.5% |
| LeJEPA objective, 6,000 steps | Matched-pair network trained on 1,500 states, run 1 | 0.916 | 0.842 | 99.5% |
| LeJEPA objective, 6,000 steps | Matched-pair network trained on 1,500 states, run 2 | 0.918 | 0.846 | 99.8% |
| LeJEPA objective, 6,000 steps | Matched-pair network trained on 4,040 states, run 1 | 0.930 | 0.864 | 100.0% |
| LeJEPA objective, 6,000 steps | Matched-pair network trained on 4,040 states, run 2 | 0.930 | 0.864 | 100.0% |
| LeJEPA objective, 24,000 steps | Exact, from the table of pictures | 0.923 | 0.860 | 100.0% |
| LeJEPA objective, 24,000 steps | Matched-pair network trained on 500 states, run 1 | 0.826 | 0.704 | 93.0% |
| LeJEPA objective, 24,000 steps | Matched-pair network trained on 500 states, run 2 | 0.820 | 0.695 | 92.9% |
| LeJEPA objective, 24,000 steps | Matched-pair network trained on 1,500 states, run 1 | 0.835 | 0.719 | 93.5% |
| LeJEPA objective, 24,000 steps | Matched-pair network trained on 1,500 states, run 2 | 0.835 | 0.718 | 92.8% |
| LeJEPA objective, 24,000 steps | Matched-pair network trained on 4,040 states, run 1 | 0.833 | 0.690 | 94.3% |
| LeJEPA objective, 24,000 steps | Matched-pair network trained on 4,040 states, run 2 | 0.833 | 0.691 | 94.3% |
| LeJEPA objective, 96,000 steps | Exact, from the table of pictures | 0.921 | 0.855 | 100.0% |
| LeJEPA objective, 96,000 steps | Matched-pair network trained on 500 states, run 1 | 0.819 | 0.690 | 92.4% |
| LeJEPA objective, 96,000 steps | Matched-pair network trained on 500 states, run 2 | 0.821 | 0.692 | 92.6% |
| LeJEPA objective, 96,000 steps | Matched-pair network trained on 1,500 states, run 1 | 0.831 | 0.708 | 92.0% |
| LeJEPA objective, 96,000 steps | Matched-pair network trained on 1,500 states, run 2 | 0.831 | 0.709 | 92.1% |
| LeJEPA objective, 96,000 steps | Matched-pair network trained on 4,040 states, run 1 | 0.831 | 0.684 | 94.3% |
| LeJEPA objective, 96,000 steps | Matched-pair network trained on 4,040 states, run 2 | 0.832 | 0.685 | 94.1% |

**Supplementary Table 34. The exact ceiling and its estimates in the toy world.** The network takes the left view as input and is trained to reproduce the right-view anchor model's embedding.

Supplementary Table 35 gives the alignment between separately trained left-view and right-view models of the convolutional design, with 16 outputs, together with the alignment of the two exact solutions.

| Objective | Steps | Left model against the exact solution, two runs | Two runs of the left model: top-10 | Two runs of the left model: canonical correlation | Left model against right model: top-10 | Left model against right model: canonical correlation |
| :---- | :---- | :---- | :---- | :---- | :---- | :---- |
| Whitened | 6,000 | 1.000 and 1.000 | 100.0% | 1.000 | 100.0% | 0.852 |
| LeJEPA | 6,000 | 0.563 and 0.593 | 78.3% | 0.666 | 38.0% | 0.498 |
| LeJEPA | 24,000 | 0.862 and 0.883 | 96.1% | 0.797 | 77.9% | 0.670 |
| LeJEPA | 96,000 | 0.897 and 0.898 | 96.4% | 0.827 | 86.2% | 0.713 |
| The two exact solutions |  | 1.000 by definition |  |  | 100.0% | 0.852 |

**Supplementary Table 35. Separately trained left-view and right-view models in the toy world.** Convolutional design, 16 outputs.

![Supplementary Figure 3](figures/supplementary-figure-3.png)

**Supplementary Figure 3. The toy world.** **a**, Correlation between the two views of a training pair along each of the first 30 directions of the exact solution, after the constant direction. A model with 16 outputs takes the directions to the left of the dashed line, where the correlation drops and the solution is unique. **b**, Mean canonical correlation between a trained left-view model and the exact solution, for each design and objective with 16 outputs. Bars are the mean of two runs at 6,000 steps, and of one or two runs at 96,000 steps.
