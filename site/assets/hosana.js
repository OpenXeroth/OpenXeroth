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

// Illustrative rehearsal. All coordinates and movement stay in this page.
function practice(root) {
  const get = selector => root.querySelector(selector);
  const el=get('.practice-view'), svg=get('svg'), box=get('.selection');
  const mark=get('.pin'), hold=get('.boundary'), status=get('output');
  const animals=[...svg.querySelectorAll('use')].filter(u=>u.href.baseVal==='#buck');
  const initial=[160,20,640];
  const limit=(x,max)=>Math.max(0,Math.min(max,x));
  let [x,y,w]=initial, offset=0, down, timer, action, selected;
  function draw() {
    x=limit(x,960-w); y=limit(y,400-w*9/16);
    svg.setAttribute('viewBox',[x,y,w,w*9/16].join(' '));
    animals.forEach((node,i)=>node.setAttribute('transform','translate('+offset+' 0)'+(i?' translate(0 396) scale(1 -.46)':'')));
    mark.hidden=!selected;
    if(selected) {
      mark.style.left=100*(selected[0]+offset-x)/w+'%';
      mark.style.top=100*(selected[1]-y)/(w*9/16)+'%';
    }
  }
  function stop(text) {
    clearTimeout(timer);cancelAnimationFrame(action);
    down=selected=null;hold.hidden=box.hidden=true;
    status.value=text; draw();
  }
  function move(cx,cy,width) {
    stop(width<w?'Framing':'Centring');
    const begin=performance.now(),old=[x,y,w];
    function tick(t) {
      const k=1-(1-limit((t-begin)/820,1))**3;
      [x,y,w]=[cx-width/2,cy-width*9/32,width].map((v,i)=>old[i]+k*(v-old[i]));
      draw();
      if(k<1)action=requestAnimationFrame(tick);
      else status.value='View framed';
    }
    action=requestAnimationFrame(tick);
  }
  function follow(px,py) {
    stop('Following the selected detail');
    if(px-offset<510||px-offset>602||py<175||py>270) {
      status.value='Double-click the waterbuck to follow';return;
    }
    selected=[px-offset,py];hold.hidden=false;
    let last=performance.now(),direction=-1;
    function tick(t) {
      const dt=limit((t-last)/1000,.05);last=t;
      offset+=direction*dt*51;
      if(offset< -308||offset>149)direction*=-1;
      const dx=selected[0]+offset-x-w/2,dy=selected[1]-y-w*9/32;
      const outside=Math.abs(dx)>.175*w||Math.abs(dy)>.175*w*9/16;
      if(outside){x+=dx*dt*1.1;y+=dy*dt*1.1;}
      const message=outside?'Following':'Holding the shot';
      if(status.value!==message)status.value=message;
      draw();action=requestAnimationFrame(tick);
    }
    action=requestAnimationFrame(tick);
  }
  const pos=e=>{
    const r=el.getBoundingClientRect();
    return [limit((e.clientX-r.left)/r.width,1),limit((e.clientY-r.top)/r.height,1)];
  };
  let last;
  el.onpointerdown=e=>{
    if(!e.isPrimary||e.button!==0)return;
    stop('Choose a view');el.setPointerCapture(e.pointerId);
    down=pos(e);
  };
  function drag(e) {
    const [u,v]=pos(e),[a,b]=down;
    const size=Math.min(Math.max(Math.abs(u-a),Math.abs(v-b)),u<a?a:1-a,v<b?b:1-b);
    const l=u<a?a-size:a,t=v<b?b-size:b;
    box.hidden=size<.018;
    Object.assign(box.style,{left:l*100+'%',top:t*100+'%',width:size*100+'%',height:size*100+'%'});
    return [l+size/2,t+size/2,size];
  }
  el.onpointermove=e=>{if(down)drag(e);};
  el.onpointerup=e=>{
    if(!down)return;
    const [a,b,size]=drag(e),cx=x+w*a,cy=y+w*b*9/16,now=performance.now();
    down=null;box.hidden=true;
    if(size>=.018){last=null;move(cx,cy,Math.max(100,w*size));}
    else if(last&&now-last.time<325&&Math.hypot(a-last.a,b-last.b)<.05){last=null;follow(cx,cy);}
    else{last={a,b,time:now};timer=setTimeout(()=>{last=null;move(cx,cy,w);},325);}
  };
  el.onpointercancel=()=>stop('Stopped');
  get('[data-action=reset]').onclick=()=>{[x,y,w]=initial;offset=0;stop('Ready to practise');};
  get('[data-action=stop]').onclick=()=>stop('Stopped');
  get('[data-action=follow]').onclick=()=>{[x,y,w]=initial;offset=0;follow(530,219);};
  document.addEventListener('keydown',e=>{if(e.key==='Escape')stop('Stopped');});
  document.addEventListener('visibilitychange',()=>{if(document.hidden)stop('Paused');});
  draw();
}
if(typeof document!=='undefined'&&document.querySelector('#practice'))practice(document.querySelector('#practice'));
