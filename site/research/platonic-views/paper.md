# Good views, scale and a measured gap: how far separately trained radar and camera models agree

14 December 2026

Graham Wallington and Jackie Lighten, Xeroth AI Limited

## Abstract

A recent theorem says that two models trained separately, each on good views of its own kind of data, should reach the same description of the world up to a rotation; that is, differing only in how their internal coordinates are oriented. A second says that a finished model of one kind of data sets a ceiling on how well any model of another kind can be lined up with it. We test the first on two satellite sensors that see the same places, the Sentinel-1 radar and the Sentinel-2 camera, and compare what separate training reaches with what a network trained on matched pairs reaches against the same finished models. ResNet-50 models are trained from scratch, each on one sensor. Matched radar and camera pictures are used only to fit one rotation on 1,000 tuning places, and to train the comparison network. Scoring is on 10,362 test places in regions no model was trained on.

Trained on two dates of each place, with the same spatial alteration, separately trained radar and camera models find the same place in the first ten of 3,454 in 26.4% of cases (95% interval 21.9 to 30.1), against 3.3% when both views come from one date. The gain is 23.0 points (18.2 to 26.9). In the quantity the second theorem is stated in, the mean correlation between the two embeddings along directions fitted on separate tuning places, they reach 0.31. A network shown matched pairs and trained to reproduce one sensor model's embedding from the other sensor's pictures reaches 0.52 against the same target models, and 48.6 to 52.2% retrieval. The difference of 0.21 is an observed difference between two estimated scores. The theorem says the ceiling is at least the network's true score; it does not turn the difference between two estimates into a guaranteed bound. The difference is the same against three independently trained target models of each sensor and in three training runs of the network, and it is 0.25 with all 144,178 places.

The ceiling itself is not measured. From a model's own pictures, where everything is available, the same kind of network reaches 0.92 to 0.95 and not 1. With every set of places passed over about 140 times, separate agreement is 4.0%, 11.4%, 26.4%, 30.2% and 32.4% from 3,973 to 144,178 places: it rises steeply up to 35,755 places and by a few points for each doubling beyond. Three times the training on a fixed set lowers retrieval by 2.9 points while the mean correlation rises from 0.31 to 0.32. The whitened objective and LeJEPA give the same retrieval (a difference of 0.5 points, interval -1.1 to 2.5) but not the same mean correlation (0.35 against 0.31). In a small listed radar world, networks trained with the whitened objective recover the exact solution of each view's own training problem. Pairs of dates improve retrieval between separately trained sensor models, and matched training recovers more agreement. How much agreement the two sensors allow remains unknown.

## 1. Introduction

The Platonic Representation Hypothesis (Huh and others, 2024) holds that models trained on different kinds of data come to describe the world in the same way. Two recent theorems by Balestriero and LeCun make the idea precise for joint-embedding training, in which a model learns to give two views of the same thing the same embedding (the list of numbers the model outputs for an input).

The first (October 2026) says that two models trained separately, on different kinds of data, reach the same embedding up to a rotation when each is trained on good views: two independent observations of the same scene, rather than two altered copies of one observation. The authors test it on text and images and state that their image models were mostly not trained on good views.

The second (30 November 2026) takes one finished, frozen model (the anchor) and says that no model of another kind of data, however it is trained and on however many matched pairs, can be lined up with the anchor better than the part of the anchor's embedding that the other kind of data can predict. That limit is the ceiling. The paper proves it exists and that training on suitably chosen views reaches it. It does not measure it for a pair of physical sensors.

Both are statements about what should happen. This paper tests the first on two real sensors that look at the same places, the Sentinel-1 radar and the Sentinel-2 camera, and uses the second to frame a comparison: against one frozen model, how do separately trained models of the other sensor score beside a network trained on matched pairs? Satellite archives give good views for free, because each place is pictured on several dates. We ask four questions.

1. Do good views bring separately trained radar and camera models together, and how far?
2. Against the same finished model, how much higher does a network trained on matched pairs score than separately trained models do?
3. What do more places and more training change?
4. In a world small enough to compute the right answers exactly, do networks trained as ours are reach them?

Matched radar and camera pictures enter in three places, and it matters which. The separately trained models never see them. Scoring uses them: one rotation between two models is fitted on 1,000 matched tuning places, and the directions for the mean correlation on 4,040. The comparison network is trained on them. Agreement is scored by retrieval after a fitted rotation, the kind of measure the theorems' authors and DuoJEPA report, and by an estimate of the quantity the second theorem is stated in.

The study is exploratory. The same test places scored every model, every saved point in training and every variant, and the mean correlation, the search among nearby places and the intervals were added after the first results were seen.

## 2. Related work

**The theorems.** Balestriero and LeCun (October 2026) consider a finite world whose states each kind of data renders injectively (every observation determines the state). They prove that joint-embedding models trained separately agree up to a rotation when their positive pairs follow the same law over pairs of world states and the best solution is unique up to a rotation, which they prove for a whitened objective when the spectrum of the pairing has a gap and leave as an assumption for LeJEPA. The statement is about exact minimisers on the whole population. They call views good when the two are observations of world states that the world itself relates, each with its own independent nuisance, and bad when they are corruptions of one observation. They note that matched pairs enter only through the rotation, and report retrieval with the rotation fitted on 1,000 and on 30,000 pairs. Their November 2026 paper fixes one frozen model, the anchor, and proves that every whitened model of another kind of data satisfies a bound: its best agreement with the anchor after a rotation is at most the mean of the largest correlations between the anchor and what the other kind of data can predict of it. It also proves that when the anchor was itself trained on good views, good views of the same pairing law in the other kind of data reach that ceiling, under the same idealised conditions. Liang and others (2023) and Shihata (2026) argue the same cap in other forms.

**When the solution is not unique.** Li (2026) shows that when both views are the same state, the training objective has many equally good solutions. Xu (2026) gives worked cases in which good views do not lead to a solution unique up to a rotation under Gaussian-regularised joint-embedding objectives such as LeJEPA. Training on pairs recovers what the pairs share only up to a smooth remapping (Yao and others, 2024; Daunhawer and others, 2023), and which features a network finds depends on its design (Saunshi and others, 2022; Cabannes and others, 2023). Johnson, El Hanchi and Maddison (2022) show networks recovering exactly computed solutions on constructed tasks.

**Pairs of dates in remote sensing.** Using two dates of a place as the two views is not new. Seasonal Contrast (Mañas and others, 2021) and Geography-Aware Self-Supervised Learning (Ayush and others, 2021) both build positive pairs from repeated pictures of a location. What is tested here is how that choice changes the agreement between two sensor models trained apart.

**Measured agreement.** DuoJEPA (Gokmen and others, 2026) is the closest comparison. It trains radar and camera encoders on SSL4EO-S12 and scores top-10 retrieval among 4,000 BigEarthNet images. Its translator retrieves the paired image in 77 to 79% of cases, and a rotation between the two jointly trained encoders retrieves 70.4 and 69.5%. For two LeJEPA encoders trained independently for 20,000 steps on corruptions of one picture, a rotation retrieves 7.1 and 11.4% (17.6 and 20.6% after standardising each feature). The data, the number of candidates and the fitting differ from ours, so these figures are a precedent and not a ranking. Chen and Bonner (2025), Mahner and others (2026) and Radwan (2026) find that what models share carries the meaning and that a small core is common to many models. Koepke and others (2026) find that convergence with model size is weak in existing models. Tjandrasuwita and others (2025) find that agreement falls as each kind of data holds more that the other lacks, on made-up data and rewritten captions. Duraphe and others (2026) find models of different astronomical instruments share geometry without sharing physical meaning.

**What this paper adds.** On one geographically held-out satellite benchmark, it measures how pairs of dates change the retrieval between radar and camera models trained apart, and how much higher a network trained on matched pairs scores against the same frozen targets, up to every training place the dataset has. We did not find either measurement in the papers above. The search was not exhaustive.

## 3. Methods

### 3.1 Data

SSL4EO-S12 version 1.1 (Blumenstiel and others, 2025) pairs Sentinel-1 radar pictures (two channels, VV and VH, in decibels) with Sentinel-2 camera pictures (Level-2A, 12 bands) of the same places, on four dates about three months apart. Its training part holds 243,968 places in 477 files. We used all of them, at the dataset's revision 97a91733.

Places were assigned to training, tuning and test regions by 5-degree blocks of latitude and longitude, with a 25 km buffer between regions of different kinds; places in a buffer were dropped, leaving 237,560. A training place is one in a training region whose four dates are all usable: no missing pixels, and the radar picture within 15 days of the camera picture. There are 144,178 such places. The models read the central 128 by 128 pixels (1.28 km) of each 264 by 264 picture.

### 3.2 Test places

All tuning and test places lie in tuning and test regions, so they are at least 25 km from every training place, and they come from the 359 files that hold none of the held places described below. Each place is scored on its two usable dates that lie furthest apart. The dataset pairs a radar picture with each camera picture of a date; the two are not taken at the same moment (a usable date has them within 15 days), so "same date" below means the same one of the four dates, not the same instant. 4,040 tuning places fit the whitening of each model and, for the first 1,000 of them, the rotation between two models. The test places form three separate pools of 3,454 (10,362 in all). Every figure is the mean over the three pools.

### 3.3 Models and training

Every model is a ResNet-50 with a projector giving 128 numbers, trained from scratch with 256 places a step. A model sees one sensor only. Two training objectives are used:

- **LeJEPA** (Balestriero and LeCun, 2025): pulls the two views' embeddings together and pushes the spread of embeddings toward a standard Gaussian, with weight 0.05 on the spreading term. This is the main objective, used unless stated.
- **The whitened objective**: the two views are centred together, S is their pooled spread and C their cross-spread, and the loss is 128 minus the trace of S⁻¹C. It is 0 when the views agree exactly after whitening, and shrinking the outputs cannot lower it. Its best solution is the one the theorems describe.

The two views of a place given to a model are one of four kinds:

- **one date, no spatial change**: one picture, twice;
- **one date, altered** (bad views): one picture, each view zoomed to 75-100% of the window at a random position and flipped left to right and top to bottom at random;
- **two dates, no spatial change**: two dates of the place, at least 45 days apart;
- **two dates, altered** (good views): two dates, each zoomed and flipped as above.

In all four, every band of each view is also multiplied by a random number between 0.8 and 1.2 and has a random number between -0.2 and 0.2 added, so no view is strictly unaltered. "Alteration" below means the spatial changes. The one-date kinds draw one of the four dates evenly; the two-date kinds draw a pair of usable dates. Radar and camera models of one run see the same places and dates in the same order. The random zooms, flips and band changes are drawn separately for each sensor. Each kind is trained three times (runs 1 to 3) per sensor, except the two largest numbers of places below, trained twice.

The main models are trained for 19,531 steps on 35,755 training places drawn from 118 of the files, which we call the held places. Further models change one thing at a time from the good-views model:

- **one alteration only**: two dates with zoom only, flip only, or shift only;
- **fewer outputs**: 16 or 32 instead of 128;
- **more or fewer places**: 3,973 and 11,918 places (subsets of the held places), 71,661 places and all 144,178 places (each set contains the smaller ones). The held places are trained for 19,531 steps, which is about 140 passes over them, and every other set is trained for the same number of passes: 2,170, 6,510, 39,144 and 78,757 steps. The two smaller sets are also trained for the full 19,531 steps, which is about 1,259 and 420 passes over them. The learning rate rises over the first 2% of a model's steps and falls on a cosine to one thousandth, so a model stopped part of the way through a long schedule is not at the same point as a finished short one;
- **longer training**: three times the steps (58,593) on the held places;
- **half the pairs from two dates**: each pair is two dates with probability one half, and otherwise one date twice, both altered.

Every 1,953 steps a copy of each model is kept, so agreement can be followed through training.

A camera model with a different design, a ViT-S/16 transformer trained with the whitened objective on good views, is used to ask whether the directions shared with radar are also shared with another camera network.

### 3.4 The measures of agreement

**Retrieval after a rotation.** This is the kind of measure Balestriero and LeCun (October 2026) and DuoJEPA (Gokmen and others, 2026) report, with our own choices of pool and fit. Each model's embeddings are whitened on its tuning pictures. One rotation is fitted between the two models on 1,000 matched tuning places (orthogonal Procrustes). The score depends on that number: section 5.5 gives it for 250 and 4,040. Then each test picture from model a is asked to find the same place's picture from model b among the 3,454 places of its pool, by cosine similarity. The score is the share of places whose right partner is among the first ten. Guessing gives 0.29%. Places that score exactly the same as the right one share the rank between them; no such tie occurred in any satellite retrieval (0 of 17.0 million place lookups in 4,914 retrievals). Unless stated both pictures are of the same date, the score is radar to camera, and the figure is the mean over all pairings of the three radar and three camera runs.

**The mean correlation, an estimate of the theorem's quantity.** The November theorem is not about retrieval. For embeddings whitened on the whole population, it bounds the best agreement after a rotation, which is the mean of the canonical correlations between the two embeddings. It runs from 0 (unrelated) to 1 (identical up to a rotation). We estimate it as follows: each model is whitened on its tuning places (both dates), the directions are fitted on the 4,040 tuning places, and the correlation along each fixed direction is measured on the test places and averaged over the 128 directions. Fitting on separate places keeps the figure from being flattered. It is an estimate of the theorem's quantity and not the quantity itself: whitening and directions fitted on 4,040 places lose some of the true agreement, and they need not lose the same amount for every model. Two models can retrieve perfectly and still be far from 1, if the directions they share are enough to tell places apart. We call it the mean correlation.

**Retrieval among nearby places.** Finding a place among 3,454 spread over the world can be done from climate and land cover alone. As a harder test, each place is also searched for among its 100 nearest test places only (the 100th is a median 256 km away). We report how often the right place is first (1% by guessing) and in the first ten (10% by guessing).

**Intervals.** The test places fall in 48 blocks of 5 degrees, and places in a block resemble each other. The three radar and three camera runs give nine pairings that are not nine independent measurements. Each 95% interval therefore comes from 2,000 resamples that draw blocks with replacement and, at the same time, radar runs and camera runs with replacement. Differences between two conditions are resampled together.

**Shared directions.** After whitening, the canonical correlations between two models are fitted on the tuning pictures and measured on test pictures. A direction is counted as shared when its correlation on the test pictures exceeds 0.5.

### 3.5 Networks trained on matched pairs

The ceiling of the November theorem belongs to one finished model, the target. It is the best agreement any function of the other sensor's picture can have with the target's embedding. It cannot be computed for real sensors. A network that reads the other sensor's picture is one such function, so its true agreement with the target is at most the ceiling, and a separately trained model's true agreement is at most the ceiling too. Writing C for the ceiling, P for the network's true agreement and S for a separately trained model's, C - S is at least P - S. That is the reason to train such a network. It does not make the difference between our two measured scores a guaranteed bound, because each measured score is an estimate that falls below the true one by an unknown amount, and the two shortfalls need not be equal. We report the measured difference with its interval.

A fresh ResNet-50 is trained, on one sensor's pictures, to give the embedding that a finished good-views model of the other sensor gives for the same place. This uses matched radar and camera pairs, which the separately trained models never see. In the same-date version the target is the embedding of the same date; in the other-date version it is the embedding of the other date of a two-date pair. It sees the same places, dates and alterations as the good-views models, for the same number of steps, with mean squared difference as the loss. Its output on the test pictures is scored against the finished model's embedding by the measures of section 3.4. We also report the share: the fraction of the target's whitened embedding of the test places that the output reproduces through a linear map fitted on the 4,040 tuning places (R squared, over all directions), and retrieval through that fitted linear map in place of the rotation.

The comparison is between two ways of training, not a clean test of matched pairs alone. The network differs from a separately trained model in its training signal, in having a finished teacher, in its loss, and in seeing one view of each example and not two. Equal numbers of steps do not make the information or the computing equal.

To see how the network's score depends on how it is trained, we trained it in further ways on the 35,755 places, changing one thing at a time:

- the target whitened in every direction, as the scoring whitens it, instead of scaled by one overall factor;
- the pictures shown unaltered;
- both of these, and both at three times the training;
- the whitened target at three times the training, with altered pictures;
- runs 2 and 3 of each sensor's finished model as the target, instead of run 1;
- the network itself trained twice more against run 1, from different random starts;
- on all 144,178 places, the models trained on all places as the target.

Controls: the same training from the finished model's own sensor, where the whole embedding is available in the picture and a perfect network would score 1; scoring with places wrongly matched; and training on a third of the places and on all 144,178.

### 3.6 The listed world

To check what networks trained like ours reach when the answer is known, we built a small made-up radar world. It has eight ground cells, each empty or holding an object of height 1 or 2: 6,561 states. A picture is the noise-free range profile seen from the left or from the right, with shadow behind objects and tall objects displaced toward the sensor. Between the two views of a training pair each cell is redrawn with probability 0.3, which plays the part of a second date. Because every state can be listed, three things can be computed from the table of which pictures occur together: the exact solution of the whitened objective for each view's own training problem; the agreement between the left view's exact solution and the right view's; and, for a given finished right-view model, the exact ceiling of section 3.5. The world does not meet the October theorem's conditions for two sensors. Different states give the same picture (each side has 2,584 distinct pictures for the 6,561 states), so neither view determines the state. The agreement between the two exact solutions is therefore the agreement of two particular solutions and not the most that any two functions of the pictures could agree: the table of left and right pictures of the same state has 1,393 directions on which the two views agree perfectly. Three network designs are trained on it: a convolutional network, a transformer, and the convolutional network on pictures with their positions shuffled.

### 3.7 Compute

The listed world and the models on the held places were trained on one NVIDIA GPU in our own machine. Models on more places, the longer-trained models and the matched-pair networks were trained on NVIDIA A100 GPUs on Google Cloud, and embeddings were computed on NVIDIA L4 GPUs there.

## 4. Results in the listed world

In the listed world the whitened objective takes every network design to the exact solution of its view's training problem, while LeJEPA approaches it only with long training: 6,000 steps leave separately trained left and right models at 38% top-10, where the two exact solutions retrieve at 100%.

**Where the solution is unique.** For both views the correlations of the pairing table drop after 9 and after 16 directions (by 0.07 and 0.14) and are tied in blocks elsewhere. So a model with 16 outputs has one best solution, up to a rotation, and a model with 15 outputs must split a tied block.

**The whitened objective reaches it.** With the whitened objective, all three designs matched the exact 16 directions (mean canonical correlation 1.00, two runs each) and each other (100% top-10). At 15 outputs, 14 of 15 directions matched and the designs still agreed with each other at 97-100%. A left-view and a right-view model trained separately reached the agreement of the two exact solutions, a mean canonical correlation of 0.852 against 0.852, and 100% top-10.

**LeJEPA gets there slowly.** Convolutional networks trained with LeJEPA, 16 outputs:

| Training steps | Model against exact solution (canonical correlation) | Two runs of the left model (top-10) | Left model against right model (top-10) | Left model against right model (canonical correlation) |
| --- | --- | --- | --- | --- |
| 6,000 | 0.56-0.59 | 78.3% | 38.0% | 0.50 |
| 24,000 | 0.86-0.88 | 96.1% | 77.9% | 0.67 |
| 96,000 | 0.90 | 96.4% | 86.2% | 0.71 |
| The two exact solutions | 1.00 | 100% | 100% | 0.85 |

After 6,000 steps the transformer reached only 0.25-0.33 against the exact solution, and a convolutional network and a transformer agreed at 3-8%. After 96,000 steps all three designs reached 0.88-0.90 against the exact solution and agreed with each other at 92-96% top-10.

**A trained estimate of the ceiling always falls below the exact one.** Here the best possible prediction of the right-view model's embedding from the left view can be computed, so the method of section 3.5 can be checked against the truth. A network trained on up to 4,040 states, and scored on 1,000 states it never saw, was below the exact ceiling in every case. The exact figure is computed over all states and the trained network's on the 1,000 test states with directions fitted on those states, so the two columns are not computed in the same way (ranges are over 500, 1,500 and 4,040 training states and two runs):

| Target model | Exact ceiling: canonical correlation | Trained network | Exact ceiling: share | Trained network | Exact ceiling: top-10 | Trained network |
| --- | --- | --- | --- | --- | --- | --- |
| Whitened objective, 6,000 steps | 0.92 | 0.82-0.84 | 0.85 | 0.68-0.73 | 100% | 86.7-89.8% |
| LeJEPA, 6,000 steps | 0.97 | 0.88-0.93 | 0.94 | 0.79-0.86 | 100% | 99.4-100% |
| LeJEPA, 24,000 steps | 0.92 | 0.82-0.84 | 0.86 | 0.69-0.72 | 100% | 92.8-94.3% |
| LeJEPA, 96,000 steps | 0.92 | 0.82-0.83 | 0.86 | 0.68-0.71 | 100% | 92.0-94.3% |

The trained network falls 0.04 to 0.10 short in canonical correlation and 0.07 to 0.18 short in share. The distance from the trained network to the exact ceiling is not small or constant. The shortfall on the satellites cannot be read off from these figures, because the pictures and the learning problem differ. In one case the network retrieves perfectly (100% top-10) while falling 0.07 short in share: retrieval and the theorem's quantity are different measures.

Many states of this world produce the same picture (the 6,561 states give 2,584 distinct pictures on each side), so tied scores are common here: 295 of the 1,000 test states have a tie. Ties share the rank, as in section 3.4.

## 5. Results on the satellites

Separately trained radar and camera models reach a canonical correlation of 0.31 and 26.4% top-10 retrieval when trained on good views; a network trained on matched pairs reaches 0.52 and about 50% against the same target models.

### 5.1 Good views bring separately trained sensors together

Radar to camera on 3,454-place pools of new test places, 35,755 training places, LeJEPA, mean of nine run pairings with its 95% interval:

| How each model was trained | Top-10 | Mean correlation | First among 100 nearest places |
| --- | --- | --- | --- |
| Not trained | 0.6% (0.5 to 0.7) | 0.02 | 1.5% |
| One date, no spatial change | 0.5% (0.4 to 0.6) | 0.01 | 1.3% |
| Bad views: one date, altered | 3.3% (2.5 to 4.4) | 0.09 | 4.2% |
| Two dates, no spatial change | 14.0% (10.0 to 17.0) | 0.20 | 16.7% |
| Good views: two dates, altered | 26.4% (21.9 to 30.1) | 0.31 | 25.0% |
| Good views, whitened objective | 26.9% (22.1 to 30.7) | 0.35 | 25.6% |
| Good views, places wrongly matched | | 0.00 | |
| Two runs of the camera model, good views | 95.5% | 0.77 | 90.3% |
| Two runs of the radar model, good views | 98.1% | 0.79 | 95.5% |

Good views raise top-10 retrieval by 23.0 points over bad views (interval 18.2 to 26.9), a ratio of eight. Two dates help without spatial alteration (14.0% against 0.5%), and alteration adds 12.4 points with two dates (10.5 to 14.5) against 2.9 with one, so the two work together. The two training objectives cannot be told apart by retrieval: the whitened objective is 0.5 points above LeJEPA (-1.1 to 2.5), an interval that leaves room for a small difference either way. They can be told apart by the mean correlation, 0.35 against 0.31. So equal retrieval does not show that the objective makes no difference to the embedding. With the whitened objective the other rows are 2.1% (one picture twice), 4.5% (bad views) and 8.7% (two unaltered dates).

Agreement is not only a matter of telling regions apart. Among its 100 nearest places, a radar picture finds the right camera picture first in 25.0% of cases with good views, against 1% by guessing and 4.2% with bad views, and in the first ten in 63.8%.

The intervals are wide because the test places fall in only 48 blocks. The differences are much better determined than the levels, because both conditions are scored on the same places.

**One spatial change at a time.** With two dates and one change only, LeJEPA models reach 15.6% with the zoom about the centre, 22.2% with flips and 28.3% with the window moved by up to 16 pixels, against 26.4% with the standard zoom and flips. The moved window brings in ground outside the central patch and avoids resampling, so it changes several things at once; why it scores highest is not established.

**Number of outputs.** Good-views models with 16 outputs agree at 12.5%, with 32 at 23.1%, and with 128 at 26.4%.

**One tenth of training.** After 1,953 steps the order is different. LeJEPA: bad views 1.9%, two dates with no spatial change 11.7%, good views 4.6%. Whitened objective: 2.4%, 10.6% and 7.2%. Pairs of dates without spatial change score higher early, and the alteration pays off only later in training.

**Agreement falls as the inputs share less.** Whitened models trained on two dates with no spatial change, top-10 between the two models named:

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

### 5.2 Against the same targets, a network trained on matched pairs scores 0.21 higher

Every row of this table is scored against the same finished model: run 1 of the camera model (left pair of columns) or run 1 of the radar model (right pair). All are trained on the 35,755 places and scored on the same date.

| What is scored against the finished model | Camera target: top-10 | Camera target: mean correlation | Radar target: top-10 | Radar target: mean correlation |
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

**The measured difference.** The network as first trained reaches a mean correlation of 0.515 against the camera target and 0.517 against the radar target. The separately trained models reach 0.309 and 0.310 against the same targets. The differences are 0.206 and 0.207. With the target whitened they are 0.213 and 0.214, so the result does not depend on having picked the best variant. These are differences between estimated scores (section 3.5), not bounds. In retrieval the network is 22.4 points ahead against the camera target (interval 17.8 to 25.9) and 26.0 against the radar target (22.1 to 29.2). Scored with places wrongly matched, every network gives 0.2 to 0.4%.

**The gap does not depend on which finished model is the target.** Against runs 2 and 3 of the camera model the network reaches 49.9% and 48.8% (canonical correlation 0.51 and 0.51), where the separately trained radar models reach 27.3% and 25.5%. Against runs 2 and 3 of the radar model it reaches 51.2% and 51.6% (0.52 and 0.51), where the separately trained camera models reach 26.1% and 25.7%. Across the six targets the network leads by 22.4 to 26.0 points.

**What changes the network's score.** Whitening the target changes little (0.515 to 0.522 and 0.517 to 0.524). Showing the pictures unaltered makes the network much worse (48.6% to 35.7%, and 52.2% to 37.9%), and worse again with three times the training: without alteration it fits its training places and does not carry over to new ones. Alteration is not a handicap for this network; it is what lets it generalise. Training three times as long, with the whitened target and altered pictures, also lowers the network: 42.3% and 46.3% (intervals 34.3 to 47.8 and 39.2 to 51.2), still 16.0 and 20.0 points above the separately trained models (intervals 12.0 to 19.5 and 16.3 to 23.2). On a fixed set of places the network is best at the standard length of training; what raises it is more places.

**The ceiling is not measured.** From the target's own sensor, every part of the embedding is in the picture and a perfect network would score a canonical correlation of 1 and a share of 1. The network reaches 0.92 to 0.95 and a share of 0.85 to 0.89, while retrieving at 97.5 to 99.7%. So this kind of network leaves 0.05 to 0.08 of canonical correlation unexplained even when nothing is missing from its input, and near-perfect retrieval does not mean identical embeddings. The 0.48 the network leaves across sensors cannot be put down to the sensors alone, and how much of it is out of the other sensor's reach is not measured here.

**A fitted linear map in place of the rotation.** Scoring the network's output through a linear map fitted on the 4,040 tuning places, in place of whitening and a rotation, gives 51.8% and 53.2%, against 48.6% and 52.2% by the standard measure. Section 5.5 applies the same map to the separately trained models. Among the 100 nearest places the network finds the right place first in 40.9% and 45.1% of cases, where the separately trained models reach 25.0% and 23.2%.

**More places raise the network's score.** The network as first trained, same date, against run 1 of each sensor's 35,755-place model:

| Training places | Camera target: top-10 | Mean correlation | Share | Radar target: top-10 | Mean correlation | Share |
| --- | --- | --- | --- | --- | --- | --- |
| 11,918 | 34.7% | 0.41 | 0.19 | 37.8% | 0.41 | 0.20 |
| 35,755 | 48.6% | 0.52 | 0.28 | 52.2% | 0.52 | 0.30 |
| 144,178 | 55.6% | 0.56 | 0.33 | 59.7% | 0.58 | 0.36 |

The network's score is still rising at 144,178 places. Against these fixed targets its lead over the separately trained models trained on all places is 22.8 points for the camera target (interval 19.4 to 25.4) and 36.9 for the radar target (31.3 to 40.9), so the size of the lead depends on the direction.

**All places, identical targets.** The models trained on all 144,178 places were also used as targets. Against run 1 of the all-places camera model, the separately trained all-places radar models reach 32.7% (canonical correlation 0.37) and a matched-pair network trained on all places reaches 59.4% (0.63). Against run 1 of the all-places radar model, the separately trained camera models reach 31.5% (0.37) and the network 61.4% (0.62). The intervals on the network's figures are 50.6 to 65.3 and 54.9 to 66.0. It leads the separately trained models by 26.7 points (21.6 to 30.3) and 29.9 points (25.9 to 33.3), and by 0.25 in canonical correlation. On 35,755 places the lead was 0.21. Four times the places raised the matched-pair network by more than they raised separate training, so the difference did not narrow. The targets differ between the two sizes. Among the 100 nearest places the all-places network finds the right place first in 48.2% and 50.9% of cases.

**Repeat runs of the network.** The network on 35,755 places was trained twice more from different random starts against the same two targets. Against the camera target the three runs score 48.6%, 49.7% and 49.8%, with mean correlations of 0.515, 0.514 and 0.513. Against the radar target they score 52.2%, 51.6% and 51.0%, with 0.517, 0.519 and 0.514. Resampling the network's runs along with the separately trained runs and the test regions, the network leads by 23.2 points against the camera target (18.4 to 26.9) and 25.3 against the radar target (21.5 to 28.6). Every other network in this paper is one training run, and its interval holds the network fixed.

**Across dates.** With the target taken from the other date of the pair, the network reaches 46.3% and 46.7% on 35,755 places (canonical correlation 0.50 and 0.49) and 53.3% and 56.1% on all places. The separately trained models reach 24.2% and 25.2% against the same targets. From the target's own sensor the other date's embedding is found at 74.9% and 74.0%, with a canonical correlation of 0.76 and 0.71 and a share of 0.58 and 0.47. A model's embedding of a place on one date is therefore only partly recoverable from a picture of another date by this kind of network. How much of the rest is specific to the date and how much is the network's shortfall is not separated.

### 5.3 More places and more training

The five sizes, each passed over about 140 times:

| Training places | Runs per sensor | Steps | Passes over the places | Top-10 | Mean correlation |
| --- | --- | --- | --- | --- | --- |
| 3,973 | 3 | 2,170 | 140 | 4.0% (3.2 to 4.8) | 0.10 |
| 11,918 | 3 | 6,510 | 140 | 11.4% (9.5 to 13.1) | 0.19 |
| 35,755 | 3 | 19,531 | 140 | 26.4% (21.9 to 30.1) | 0.31 |
| 71,661 | 2 | 39,144 | 140 | 30.2% (25.7 to 33.8) | 0.35 |
| 144,178 | 2 | 78,757 | 140 | 32.4% (28.0 to 35.9) | 0.37 |

The gains between sizes are 7.4 points (5.9 to 8.8), 15.0 (12.0 to 17.6), 3.9 (2.3 to 5.3) and 2.1 (1.0 to 3.4). The three pools give 33.1%, 32.1% and 31.8% for the all-places models.

**The two smaller sets trained longer.** Trained for 19,531 steps, which is about 1,259 and 420 passes, the two smaller sets end higher: 6.8% (5.7 to 8.1) with a mean correlation of 0.15, and 17.0% (14.1 to 19.5) with 0.25. These are the runs drawn in Figure 1.

(Figure: agreement against the number of training places. The values are in the table below.)

Two runs of one sensor agree at 97.6 to 99.1% at the two largest sizes (canonical correlation 0.90).

**At equal steps.** At 19,531 steps the first three sizes rise steeply with places (6.8%, 17.0%, 26.4%). Beyond 35,755 places, 71,661 places score 28.4% and 144,178 places 27.2%: 71,661 places are 2.0 points ahead (0.7 to 3.4) and 144,178 places are 0.8 ahead, which is not resolved (-1.0 to 2.6). At about 58,600 steps, 144,178 places are 8.6 points ahead of 35,755 (7.0 to 10.1). Equal steps is an incomplete control: at step 19,531 the 35,755-place model has finished its learning-rate schedule and the all-places model is a quarter of the way through its own. The model with three times the training scores 24.8% at step 19,531 on the same 35,755 places, against 26.4% for the finished standard model.

**Three times the training lowers retrieval and raises the mean correlation.** Trained three times as long on 35,755 places, retrieval peaks at 26.6% after 182 passes over the places and ends at 23.4%, 2.9 points below the standard training (interval 1.2 to 4.9). The mean correlation rises from 0.309 to 0.324, the number of shared directions is unchanged (34.8 against 34.7), and two runs of one sensor rise to 97.4% (camera) and 98.6% (radar). The two measures move in opposite directions, so these runs do not show that the models stop learning what the sensors share. In the long runs of the two smaller sets agreement also peaks and falls back: 8.3% after 252 passes over 3,973 places, 18.0% after 210 passes over 11,918. At 144,178 places agreement stops rising after about 110 passes and holds at 32.0 to 32.5% to the end.

These runs do not separate the number of distinct places, the number of training steps and the size of the network from each other fully, and they do not show where agreement would level off with still more places. They are not a measurement of an upper limit, and they do not establish how agreement scales with places.

With half the training pairs drawn from two dates and half from one picture, agreement is 20.8%, between all two-date pairs (26.4%) and none (3.3%), while two runs of one sensor agree at 99.5 to 99.8%.

### 5.4 Shared directions

Counting directions with a canonical correlation above 0.5 on the test pictures of the first pool (both dates), radar and camera models share 9.1, 20.7, 34.7, 40.2 and 47.5 of 128 directions at the five sizes. Three times the training leaves it at 34.8; half the pairs from two dates gives 29.2.

What the camera shares with radar is partly what it shares with another camera network. A whitened ResNet-50 camera model shares 38 directions with a whitened radar model and 40 with a ViT-S/16 camera model. The overlap between the two sets, measured as the sum of squared cosines between the two subspaces, is 21.2, against 11.9 for randomly oriented subspaces of those sizes and 38 if one held the other. That figure is not a count of 21 common features. Seen from the radar model, 17 directions are shared with the ViT camera model, and 15.9 of them lie inside the 38 shared with the ResNet camera model (5.0 by chance). Two runs of the same camera model share 125 directions. These overlaps use one anchor model, one pool and one threshold. They have not been repeated across anchors, pools or thresholds, and correlated directions do not identify what they encode.

### 5.5 How far the figures depend on how they are computed

**The weight given to each region.** The 48 blocks that hold the test places are very unequal: they hold from 1 to 1,565 places, with a median of 77, and the five largest hold 45% of all test places. Counting every place equally, as everywhere else in this paper, favours the densely sampled regions. Giving every block equal weight instead:

| Top-10 | Every place equal | Every block equal | Gain with one block left out (every place equal) | Blocks with a gain |
| --- | --- | --- | --- | --- |
| Bad views | 3.3% | 3.1% | | |
| Good views | 26.4% | 18.6% | | |
| Good views less bad views | 23.0 | 15.5 | 21.5 to 23.5 | 43 of 48; all 28 with 50 places or more |
| Network less separate, camera target | 22.4 | 16.6 | 20.7 to 23.1 | 41 of 48; all 28 |
| Network less separate, radar target | 26.0 | 24.5 | 25.0 to 27.1 | 44 of 48; all 28 |
| All places: network less separate, camera target | 26.7 | 19.0 | 25.0 to 27.7 | 40 of 48; all 28 |
| All places: network less separate, radar target | 29.9 | 28.9 | 29.2 to 31.0 | 44 of 48; all 28 |

The gains are present in every block of 50 places or more, and no single block carries them. Their size depends on the weighting: the gain from good views is 23.0 points by place and 15.5 by block. Equal weight for blocks gives the very small blocks a large say, so neither figure is the right one alone.

**The number of matched places behind the rotation.** The rotation is the one step of scoring that uses matched pairs for the separately trained models. Fitting it on fewer or more of the tuning places changes every score:

| Top-10, radar to camera | 250 places | 1,000 places | 4,040 places |
| --- | --- | --- | --- |
| Bad views | 2.3% | 3.3% | 4.7% |
| Good views | 14.1% | 26.4% | 32.6% |
| Two dates, moved window only | 14.5% | 28.3% | 35.3% |
| All 144,178 places | 19.1% | 32.4% | 38.1% |
| Separate models, camera target | 13.5% | 26.2% | 32.3% |
| Matched-pair network, camera target | 32.5% | 48.6% | 51.5% |
| Separate models, radar target | 14.5% | 26.3% | 32.0% |
| Matched-pair network, radar target | 38.3% | 52.3% | 53.6% |

On 35,755 places, fitting the rotation on 4,040 places and not 1,000 adds 6.3 points to the good-views score. Training on four times the places, with four times the steps, adds 6.0. So a figure such as 32% cannot be read as the extent of agreement without its fit. The ordering of the conditions is the same at every fit, and the network's lead over the separately trained models is 19.0, 22.4 and 19.2 points for the camera target.

**A fitted linear map in place of the rotation.** A linear map with an intercept, fitted on the 4,040 tuning places from a model's output to the target's whitened embedding, is free to rescale and shear, which a rotation is not. Through that map the separately trained models reach 33.9% against the camera target and 34.0% against the radar target, and the matched-pair network 51.8% and 53.2%. The network's lead is 17.8 and 19.2 points. The map reproduces 13% and 15% of the target's embedding of the test places from the separately trained models, and 28% and 30% from the network.

**Ten places within 25 km.** The search among the 100 nearest places still reaches a median of 256 km. As a harder test, each place was searched for among itself and its nine nearest test places, keeping only places whose nine all lie within 25 km. That leaves 2,743 places in 21 blocks, and guessing puts the right place first 10% of the time. The right camera picture is first for 17.9% of radar pictures with bad views, 46.0% with two dates and no spatial change, and 57.8% with good views. Against the camera target the separately trained models reach 57.6% and the matched-pair network 68.8%. The gain from pairs of dates is therefore not a matter of telling broad regions apart. These places are in densely sampled areas, and land cover within a neighbourhood is not controlled.

**Intervals on the mean correlation.** Resampling the 48 blocks 2,000 times, with every fitted model and every fitted direction held fixed:

| Mean correlation | Value | 95% interval |
| --- | --- | --- |
| Good views, radar to camera | 0.309 | 0.286 to 0.325 |
| Network less separate, camera target | 0.206 | 0.183 to 0.220 |
| Network less separate, radar target | 0.207 | 0.195 to 0.218 |
| Whitened-target network less separate, camera target | 0.213 | 0.189 to 0.228 |
| Whitened-target network less separate, radar target | 0.214 | 0.202 to 0.225 |
| All places: network less separate, camera target | 0.257 | 0.231 to 0.272 |
| All places: network less separate, radar target | 0.249 | 0.235 to 0.264 |
| Whitened objective less LeJEPA, good views | 0.039 | 0.034 to 0.043 |
| Three times the training less standard, runs 1 and 2 of each | 0.010 | 0.005 to 0.016 |

These intervals describe the fitted scores on resampled regions. They do not include what refitting the directions or retraining a model would change, and they do not address how far each estimate falls below the theorem's quantity.

**Places the study had not used.** The dataset has a validation split of its own, 2,176 places, which no part of this study used. Of these, 283 are at least 25 km from every place in a training region, and 276 of those have two usable dates. They were scored once, after everything above, with the whitening and the rotation fitted on the tuning places as before. A pool of 276 places is far easier than one of 3,454 (guessing gives 3.6%), so each figure is set beside the same measure on 200 random draws of 276 of the test places:

| Top-10 among 276 places | The 276 unused places | Draws of 276 test places (95% range) |
| --- | --- | --- |
| Bad views, radar to camera | 20.8% | 19.4% (15.7 to 23.4) |
| Good views, radar to camera | 66.4% | 64.8% (60.7 to 69.0) |
| Good views less bad views | 45.7 | 45.4 (40.3 to 50.8) |
| Separate, camera target | 66.4% | 65.1% (60.3 to 69.9) |
| Network, camera target | 86.2% | 80.8% (76.1 to 85.5) |
| Network less separate, camera target | 19.8 | 15.8 (11.4 to 20.3) |
| Network less separate, radar target | 17.4 | 15.9 (10.9 to 21.0) |
| All places: network less separate, camera target | 9.8 | 14.6 (10.3 to 19.0) |
| All places: network less separate, radar target | 9.4 | 14.5 (10.3 to 19.0) |

The mean correlation on the unused places is 0.31 for good views and 0.51 for the network against the camera target. The gain from good views and the network's lead on 35,755 places are the same on places the study had not used. With all places the network's lead is smaller on the unused places and just below the range of the draws; resampling the regions of the unused places gives 4.9 to 15.3 and 3.9 to 16.0, and 276 places do not settle whether that differs. These are unused places, not new regions: 239 of the 276 lie in the 5-degree blocks that hold the tuning and test places, and 121 are within 25 km of a tuning place.

**Days between the radar and camera pictures.** For the date scored, the radar and camera pictures of a test place were taken a median of 3.7 days apart, more than one day apart for 82% of places, and at most 14.8 days.

## 6. Discussion

Pairs of dates improve retrieval between a radar model and a camera model trained apart, and a network trained on matched pairs scores substantially higher against the same frozen targets.

**Pairs of dates work.** Two dates with spatial alteration raise radar to camera retrieval by 23 points over one date with the same alteration. The gain survives a search among ten places all within 25 km, weighting every region equally, and fitting the rotation on fewer or more matched places (section 5.5). This is the direction the October theorem predicts. Retrieval of the same patch of ground can rest on layout, land cover or cues of the sensor and the date. It does not by itself show a common physical description.

**The difference against fixed targets.** A network shown matched pairs reaches a mean correlation of 0.52 with a finished model of the other sensor, where the separately trained models reach 0.31. The difference is the same against three independently trained targets of each sensor, holds with the network as first designed, and is 0.25 when everything is trained on all 144,178 places. The November theorem gives the reason to expect that such a difference reflects agreement that separate training did not find: the ceiling is at least the network's true score. It does not make 0.21 a bound, because both figures are estimates.

**What the theorems predict here.** The November paper proves that when the target was itself trained on good views, a model of the other kind of data trained on good views of the same pairing law reaches the ceiling. Our separately trained radar models did not reach what a network reached against the same camera targets. So one or more of the theorem's conditions does not hold for these models and data. The conditions are demanding: a finite world rendered injectively by both sensors, the same law of pairs for both, exact minimisers on the population, uniqueness up to a rotation, and a whitened objective (uniqueness under LeJEPA is assumed, not proved). A finite collection of seasonal pictures does not establish any of them. A radar picture does not determine everything a camera picture shows, the dates of the two sensors are not simultaneous, and trained networks are not exact minimisers. Li (2026) and Xu (2026) give separate reasons to doubt uniqueness. The result is therefore not a counterexample to either theorem. The only place we tested a theorem's prediction under controlled conditions is the listed world, and there only within each view: the whitened objective recovered the exact solution of each view's own training problem.

**The ceiling is not measured.** The matched-pair network is still improving with more places, falls back when trained longer on the same places, and leaves 0.05 to 0.08 from a model's own pictures, where nothing is missing. In the listed world a trained network falls 0.04 to 0.10 below a ceiling that is known exactly. We do not claim how much of each model's embedding is beyond the other sensor's reach.

**Objective and training length.** LeJEPA and the whitened objective give the same retrieval and different mean correlations (0.31 and 0.35). Three times the training lowers retrieval and raises the mean correlation. Retrieval rewards putting one place ahead of its competitors; the mean correlation rewards agreement along all 128 directions. Conclusions drawn from one do not carry to the other, and neither result tells us what the models have or have not learned.

**Places.** With every set passed over about 140 times, agreement rises steeply up to 35,755 places (4.0%, 11.4%, 26.4%) and by 3.9 and 2.1 points for each doubling beyond. Constant passes means the number of steps grows with the places, and the equal-steps comparison is confounded with the learning-rate schedule. These runs do not establish how agreement scales with places or why.

**Unaltered dates act early.** After one tenth of training, two dates with no spatial change give more retrieval than two dates with it (11.7% against 4.6% with LeJEPA). By the end the order reverses (14.0% against 26.4%).

**The open questions.** How much agreement the two sensors allow, and whether views can be designed that recover the difference without matched pairs, are the questions these results leave.

## 7. Limits

- The study is exploratory. The same test places scored every model, every saved point in training and every variant; the only places held back from all of that are the 276 of section 5.5, scored once at the end. The mean correlation, the search among nearby places and the intervals were added on 13 December, after the first results.
- One dataset, one pair of sensors, and one network family for the main models (ResNet-50 with 128 outputs, 256 places a step, the same learning rate and LeJEPA weight at every size). No setting was tuned for a size or a sensor.
- Scoring uses matched pairs: 1,000 tuning places for the rotation and 4,040 for the correlation directions. The scores depend on those numbers (section 5.5).
- The mean correlation is an estimate of the theorem's quantity. Differences between two estimates are not bounds.
- The matched-pair network on 35,755 places was trained three times against one target of each sensor; every other network is one training run. All are one design. The comparison with separate training changes several things besides the use of matched pairs.
- The test places fall in 48 blocks of 5 degrees of very unequal size, so the intervals on levels are wide and the size of a gain depends on how regions are weighted (section 5.5). Intervals resample blocks and training runs; with two or three runs per sensor the run-to-run part is coarse.
- The two largest sizes have two runs per sensor. With the passes held constant the steps grow with the places, so places, steps, the learning-rate schedule and network size are not varied independently.
- Top-10 retrieval among 3,454 places depends on the pool size. Every comparison here uses the same pools.
- Test places lie in separate regions but come from the same archive and the same seasonal sampling as the training places.
- The listed world is small and free of noise, and neither of its views determines the state. It tests the training and measuring methods, not radar, and not the two-sensor theorem.

## 8. Data and code

Everything this paper uses is in the repository OpenXeroth/platonic-views-paper. The code: the listed world in `stage0/world.py`, training in `src/platonic_views/sat.py` and `stage1.py`, the cloud jobs in `gcp/`, scoring in `analysis/stage1_score.py`, and the scoring of the unused places in `analysis/stage1_fresh.py`. The numbers: the listed world in `results/stage0/`, the satellite scores in `results/stage1/score/20261214T000219/` (`stage1_score.json` and its log), and the unused places in `results/stage1/fresh/20261213T214901/`. `results/README.md` has the table that maps each section of this paper to its file. The trained weights are in the Hugging Face repository Xeroth/platonic-views-encoders and the embeddings, evaluation places and score files in Xeroth/platonic-views-evaluation, both under `2026-12/`. The repositories are private at the time of writing. The satellite data is SSL4EO-S12 v1.1 (Blumenstiel and others, 2025).

## References

- Ayush, Uzkent, Meng, Tanmay, Burke, Lobell and Ermon (2021). [Geography-Aware Self-Supervised Learning](https://arxiv.org/abs/2011.09980). ICCV.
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
- Mañas, Lacoste, Giró-i-Nieto, Vazquez and Rodríguez (2021). [Seasonal Contrast: Unsupervised Pre-Training from Uncurated Remote Sensing Data](https://arxiv.org/abs/2103.16607). ICCV.
- Mahner, Roth, Lam, Bonner, Pereira and Hebart (2026). [Characterizing universal object representations across vision models](https://neurips.cc/virtual/2026/poster/156019). NeurIPS.
- Radwan (2026). [The Cross-Architecture Substrate](https://arxiv.org/abs/2606.07882).
- Saunshi and others (2022). [Understanding Contrastive Learning Requires Incorporating Inductive Biases](https://proceedings.mlr.press/v162/saunshi22a.html). ICML.
- Shihata (2026). [The Alignment Redundancy Bound and Decomposed JEPAs](https://arxiv.org/abs/2611.16639).
- Tjandrasuwita, Ekbote, Ziyin and Liang (2025). [Understanding the Emergence of Multimodal Representation Alignment](https://arxiv.org/abs/2502.16282).
- Xu (2026). [Good Views Are Not Enough: Global Counterexamples for Gaussian-Regularized JEPAs](https://arxiv.org/abs/2611.12137).
- Yao and others (2024). [Multi-View Causal Representation Learning with Partial Observability](https://arxiv.org/abs/2311.04056).
