// Synthetic eight-second example. Times, pan, tilt and magnification are
// sampled from the worked example in NatureCam. No live camera connection.
export const recording = [
  [0, 0, 0, 1],
  [3, 20, 0, 1],
  [3.5, 20, 0, 1],
  [6, 20, 0, 4],
  [6.5, 20, 0, 4],
  [8, 20, 4, 4]
];
export const plan = [
  [0.0, 0.0, 0.0, 1.0],
  [0.125, 0.00566, 0.00113, 1.0],
  [0.25, 0.07306, 0.01461, 1.0],
  [0.375, 0.29143, 0.05829, 1.0],
  [0.5, 0.70659, 0.14132, 1.0],
  [0.625, 1.28754, 0.25751, 1.0],
  [0.75, 1.9471, 0.38942, 1.0],
  [0.875, 2.60728, 0.52146, 1.0],
  [1.0, 3.24997, 0.64999, 1.0],
  [1.125, 3.8755, 0.7751, 1.0],
  [1.25, 4.48431, 0.89686, 1.0],
  [1.375, 5.07686, 1.01537, 1.0],
  [1.5, 5.65359, 1.13072, 1.0],
  [1.625, 6.21491, 1.24298, 1.0],
  [1.75, 6.76123, 1.35225, 1.0],
  [1.875, 7.29296, 1.45859, 1.0],
  [2.0, 7.81049, 1.5621, 1.0],
  [2.125, 8.31419, 1.66284, 1.0],
  [2.25, 8.80443, 1.76089, 1.0],
  [2.375, 9.28158, 1.85632, 1.0],
  [2.5, 9.74599, 1.9492, 1.0],
  [2.625, 10.19799, 2.0396, 1.0],
  [2.75, 10.63791, 2.12758, 1.0],
  [2.875, 11.06608, 2.21322, 1.0],
  [3.0, 11.48282, 2.29656, 1.0],
  [3.125, 11.88842, 2.37768, 1.0],
  [3.25, 12.28319, 2.45664, 1.0],
  [3.375, 12.66741, 2.53348, 1.0],
  [3.5, 13.04137, 2.60827, 1.0],
  [3.625, 13.40534, 2.68107, 1.0],
  [3.75, 13.75959, 2.75192, 1.0],
  [3.875, 14.10437, 2.82087, 1.0],
  [4.0, 14.43995, 2.88799, 1.03941],
  [4.125, 14.76656, 2.95331, 1.16441],
  [4.25, 15.08444, 3.01689, 1.31176],
  [4.375, 15.39383, 3.07877, 1.46801],
  [4.5, 15.69496, 3.13899, 1.62426],
  [4.625, 15.98805, 3.19761, 1.81272],
  [4.75, 16.2733, 3.25466, 2.03147],
  [4.875, 16.55094, 3.31019, 2.25022],
  [5.0, 16.82116, 3.36423, 2.48621],
  [5.125, 17.08416, 3.41683, 2.75965],
  [5.25, 17.34014, 3.46803, 3.03309],
  [5.375, 17.58927, 3.51785, 3.39814],
  [5.5, 17.83176, 3.56635, 3.82821],
  [5.625, 18.06776, 3.61355, 4.0],
  [5.75, 18.29731, 3.65946, 4.0],
  [5.875, 18.51944, 3.70389, 4.0],
  [6.0, 18.73217, 3.74643, 4.0],
  [6.125, 18.93301, 3.7866, 4.0],
  [6.25, 19.11944, 3.82389, 4.0],
  [6.375, 19.28925, 3.85785, 4.0],
  [6.5, 19.44068, 3.88814, 4.0],
  [6.625, 19.57259, 3.91452, 4.0],
  [6.75, 19.68449, 3.9369, 4.0],
  [6.875, 19.77656, 3.95531, 4.0],
  [7.0, 19.84962, 3.96992, 4.0],
  [7.125, 19.90508, 3.98102, 4.0],
  [7.25, 19.9449, 3.98898, 4.0],
  [7.375, 19.97146, 3.99429, 4.0],
  [7.5, 19.98746, 3.99749, 4.0],
  [7.625, 19.99575, 3.99915, 4.0],
  [7.75, 19.9991, 3.99982, 4.0],
  [7.875, 19.99994, 3.99999, 4.0],
  [8.0, 20.0, 4.0, 4.0]
];

// Linear interpolation between readings, using the same illustrative
// projection (12 drawing units per degree at 1x) for both cameras.
export function viewAt(rows, time) {
  const i = rows.findIndex(row => row[0] >= time);
  const end = rows[i < 0 ? rows.length - 1 : i];
  const start = i > 0 ? rows[i - 1] : end;
  const u = start === end ? 0 : (time - start[0]) / (end[0] - start[0]);
  const [, pan, tilt, zoom] = start.map((v, axis) => v + u * (end[axis] - v));
  return [320 + 12 * pan - 320 / zoom, 180 + 12 * tilt - 180 / zoom, 640 / zoom, 360 / zoom];
}

function setup(figure) {
  const [human, planned] = figure.querySelectorAll('svg');
  const controls = figure.querySelector('.shot-controls');
  const button = controls.querySelector('button');
  const slider = controls.querySelector('input');
  const clock = controls.querySelector('.shot-time');
  const duration = Number(slider.max);
  let frame, epoch;
  let restart = true;

  function draw(t) {
    slider.value = t;
    slider.setAttribute('aria-valuetext', t.toFixed(1) + ' seconds');
    clock.textContent = t.toFixed(1) + ' / ' + duration + ' s';
    human.setAttribute('viewBox', viewAt(recording, t).join(' '));
    planned.setAttribute('viewBox', viewAt(plan, t).join(' '));
  }
  function pause() {
    cancelAnimationFrame(frame);
    frame = null;
    restart = slider.valueAsNumber === duration;
    button.textContent = restart ? 'Replay' : slider.valueAsNumber ? 'Resume' : 'Play';
  }
  function step(now) {
    const t = Math.max(0, Math.min(duration, (now - epoch) / 1000));
    draw(t);
    if (t === duration) pause();
    else frame = requestAnimationFrame(step);
  }
  button.addEventListener('click', () => {
    if (frame != null) return pause();
    epoch = performance.now() - (restart ? 0 : slider.valueAsNumber * 1000);
    button.textContent = 'Pause';
    frame = requestAnimationFrame(step);
  });
  slider.addEventListener('input', () => {
    pause();
    draw(slider.valueAsNumber);
  });
  document.addEventListener('visibilitychange', () => {
    if (document.hidden && frame != null) pause();
  });
  draw(slider.valueAsNumber);
  controls.hidden = false;
}

if (typeof document !== 'undefined') setup(document.querySelector('.shot-demo'));
