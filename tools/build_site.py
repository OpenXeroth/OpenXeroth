from pathlib import Path
from html import escape

ROOT = Path(__file__).resolve().parents[1] / 'site'
repo = 'https://github.com/OpenXeroth/acoustic-re-id-research'
preprint = 'https://www.biorxiv.org/content/10.64898/2026.10.08.757537v1'
preprint_doi = 'https://doi.org/10.64898/2026.10.08.757537'

def page(path, title, description, body, active='', script=False, extra_script='', extra_css=''):
    links = [('/naturecam/', 'NatureCam'), ('/djuma-birds/', 'Djuma birds'), ('/research/', 'Research'), ('https://base.xeroth.ai/', 'Base stations')]
    nav = ''.join(f'<a href="{u}"'+(' aria-current="page"' if n == active else '')+f'>{n}</a>' for u,n in links)
    content = f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{escape(title)} · OpenXeroth</title><meta name="description" content="{escape(description)}"><meta name="theme-color" content="#738878"><link rel="icon" href="/assets/xeroth-green.png"><link rel="canonical" href="https://open.xeroth.ai{path}"><meta property="og:title" content="{escape(title)} · OpenXeroth"><meta property="og:description" content="{escape(description)}"><link rel="stylesheet" href="/assets/site.css">{extra_css}</head><body><a class="skip" href="#main">Skip to content</a><header class="top"><div class="wrap"><div class="nav"><a class="brand" href="/" aria-label="OpenXeroth home"><img src="/assets/xeroth-green.png" alt="" width="40" height="40">Open<span>Xeroth</span></a><nav aria-label="Main navigation">{nav}<a class="nav-github" href="https://github.com/OpenXeroth">GitHub ↗</a></nav></div></div></header><main id="main" class="wrap">{body}</main><footer><div class="wrap footer-row"><div><span>OpenXeroth is part of <a href="https://xeroth.ai">Xeroth</a>.</span></div><div class="footer-links"><a href="https://www.youtube.com/@djumacam">Djuma Cam on YouTube ↗</a><a href="https://github.com/OpenXeroth">GitHub ↗</a><a href="https://www.djuma.com/djumacam">The Djuma story ↗</a></div></div></footer>{'<script type="module" src="/assets/birds.js"></script>' if script else ''}{extra_script}</body></html>'''
    p = ROOT / path.strip('/') / 'index.html';p.parent.mkdir(parents=True, exist_ok=True);p.write_text(content)

scene='''<div class="scene" role="img" aria-label="Illustration of the landscape around a waterhole, with an observation marker"><div class="scene-label">DJUMA · SOUTH AFRICA</div><svg viewBox="0 0 500 400" fill="none" aria-hidden="true"><circle cx="330" cy="88" r="48" fill="#f8f9ee"/><path d="M-20 250Q95 185 230 244T540 225V440H-20Z" fill="#ced9c1"/><path d="M-20 289Q105 225 255 280T530 265V420H-20Z" fill="#aabd9f"/><path d="M-20 335Q110 283 250 340T530 305V420H-20Z" fill="#8da389"/><path d="M200 352Q285 324 401 350Q470 369 504 398H93Q118 374 200 352" fill="#dce5d6"/><path d="M278 363L420 363M207 376H452M256 387H484" stroke="#aabd9f"/><path d="M84 317L95 154M94 212L66 181M93 205L122 174" stroke="#657f63" stroke-width="5"/><path d="M40 166Q49 133 83 142Q96 112 119 136Q153 125 163 159Q176 177 122 175Q79 188 40 166" fill="#6f8869"/><path d="M390 300L398 235M398 260L413 245" stroke="#718c6d" stroke-width="3"/><path d="M365 239Q376 217 393 225Q410 205 432 230Q444 247 412 246Z" fill="#7c9675"/><path d="M176 127l8-4 8 4M202 117l8-4 8 4" stroke="#728877" stroke-width="2"/></svg><div class="scene-cross"></div><div class="scene-chip"><strong>People · cameras · sound</strong>At Gowrie Dam</div><div class="scene-note">DJUMA CAM · SINCE 1998</div></div>'''
wave='<div class="wave" aria-hidden="true">'+''.join(f'<i style="height:{h}px"></i>' for h in [8,15,12,24,48,28,15,55,80,45,100,68,35,16,28,56,85,46,28,14,40,69,44,24,10,18,31,20,10])+'</div>'
page('/', 'Open tools for understanding wildlife', 'OpenXeroth shares Xeroth’s open tools and research using optics, acoustics and AI. Explore NatureCam, Djuma birds and acoustic re-identification research.', f'''
<section class="hero"><div><div class="eyebrow">OpenXeroth</div><h1>Open tools for<br><em>understanding wildlife.</em></h1><p class="lead">We use cameras, sound and AI to study wildlife. We share the tools and evidence behind the work.</p><p>OpenXeroth is part of <a href="https://xeroth.ai">Xeroth</a>, whose mission is to become the trusted operating layer for autonomous AI in high-stakes environments, from protecting wildlife to protecting nations. This is where our open conservation projects and research can be explored, used and questioned.</p></div><figure class="sensing-visual"><svg viewBox="0 0 480 330" role="img" aria-labelledby="sensing-title"><title id="sensing-title">The camera and the microphone each produce their own open record</title><rect x="1" y="1" width="478" height="328" rx="24" fill="#eaf0e7"/><g fill="none" stroke="#365f47" stroke-width="3"><rect x="54" y="56" width="104" height="72" rx="12"/><circle cx="106" cy="92" r="23"/><circle cx="106" cy="92" r="10"/><path d="M168 92H280M55 231h20l8-26 13 52 12-75 13 94 12-70 12 47 12-22h28M185 231H280"/><rect x="282" y="56" width="143" height="72" rx="12"/><path d="M304 80h95m-95 24h65"/><rect x="282" y="195" width="143" height="72" rx="12"/><path d="M304 219h95m-95 24h82"/></g><g fill="#20382d" font-family="system-ui,sans-serif" font-size="18"><text x="65" y="160">Optics</text><text x="62" y="310">Acoustics</text><text x="296" y="160">Camera record</text><text x="304" y="300">Sound record</text></g></svg></figure></section>
<section class="section intro-projects"><div class="eyebrow">Explore OpenXeroth</div><h2>Choose where to begin.</h2><div class="grid3"><article class="card"><span class="number">01 / NatureCam</span><h3>Software for live wildlife cameras</h3><p>Watch Djuma Cam and see how NatureCam lets volunteers steer the camera, keeps the broadcast running and saves footage of sightings.</p><a class="link" href="/naturecam/">Explore NatureCam ↗</a></article><article class="card"><span class="number">02 / Djuma birds</span><h3>Automated identification of birds at the waterhole</h3><p>Browse daily species suggestions and listen to calls analysed with BirdNET-Cloud.</p><a class="link" href="/djuma-birds/">Explore Djuma birds ↗</a></article><article class="card"><span class="number">03 / Research</span><h3>AI research papers and articles</h3><p>Our papers and articles on what AI learns from biological recordings, and how to test it, with sources, code and data.</p><a class="link" href="/research/">Explore the research ↗</a></article></div><p class="open-hardware">Also open: <a href="https://base.xeroth.ai/">GNSS base stations</a>. Build one from a Raspberry Pi, add it to the Xeroth network, or download RINEX from the network for centimetre positioning.</p></section>''')
NATURECAM_COMPONENTS = [
    (
        'zoomie-dashboard', 'Zoomie dashboard',
        'Let volunteer operators steer the camera without logging in to the camera itself.',
        '''<h2>A control room in the browser</h2>
<p>Djuma’s volunteers, known as zoomies, take turns looking for wildlife and following it as it moves. The dashboard gives approved operators a live view and controls to pan, tilt and zoom from a browser. The picture has a short delay so an operator can see the effect of a move and stop where they want.</p>
<p>Zoomies can record a sequence of views for <a href="/naturecam/hosana/">Hosana</a> to repeat on the live camera. They can also <a href="/naturecam/hosana/#practice">practise pointing, framing and following</a> with an illustration of a waterbuck.</p>
<h2>Why separate the dashboard from the camera?</h2>
<p>Operators sign in to NatureCam with their own accounts. The dashboard sends their moves to the camera, so volunteers do not need the camera’s password or access to its settings. NatureCam gives camera control to one operator at a time so two people cannot steer against each other.</p>
<p>Viewers can follow the same camera on YouTube while a zoomie is at the controls. <a href="https://cam.djuma.com/">Open the Djuma dashboard</a> or <a href="https://www.youtube.com/@djumacam/live">watch the broadcast</a>.</p>''',
    ),
    (
        'hosana', 'Hosana',
        'Hosana was a leopard who grew up on Djuma. He spent hours watching Gowrie Dam, just as DjumaCam does. We named NatureCam’s camera assistant after him.',
        '''<h2>How a zoomie records a pattern</h2>
<p>A zoomie knows where to look along the bank at Gowrie Dam, which gaps in the trees give a clear view and where it pays to wait. A pattern lets them share that knowledge. NatureCam saves where the camera pointed, how far it zoomed in and how long it stayed there.</p>
<ol>
  <li>Open <strong>Camera patterns</strong> in the <a href="/naturecam/zoomie-dashboard/">Zoomie dashboard</a> and choose <strong>Record pattern</strong>.</li>
  <li>Move the camera as usual. Pan across the water, zoom in on the far bank and hold the view for as long as you want the audience to see it. You can also record while another zoomie drives.</li>
  <li>Name the pattern and choose <strong>Finish and save</strong>. The shared library shows who created it and how long it runs. You can edit your pattern or make a copy to try a different pace.</li>
</ol>
<h2>How Hosana plans the shot</h2>
<p>Hosana uses the recorded positions and timing to work out which adjustments belong to the same shot. It can start panning and tilting while the view is wide, then zoom in as the camera approaches the subject. The camera covers more ground early in the move and slows as it settles on the final view.</p>
<p>Some pauses matter. A zoomie can use <strong>Lock view</strong> to preserve a particular stop. During playback Hosana checks where the camera and lens actually settled before making a small correction.</p>
<h2>Handing over the camera</h2>
<p>Choose a saved pattern while you have camera control, then select <strong>Give Hosana control</strong>. From wherever the camera is pointing, Hosana finds the opening view and starts the pattern. It returns to the beginning after each pass and can keep going when the zoomie leaves.</p>
<p>Viewers always see the live picture. Only the camera moves repeat. If the waterbuck has moved on, the camera still visits the same spot. A zoomie can take control at any time to follow the action, stop the pattern or choose another one.</p>''',
    ),
    (
        'restreamer', 'Restreamer',
        'Deliver the broadcast to YouTube and give operators a way to check and switch its feeds.',
        '''<h2>The handoff to YouTube</h2>
<p>Restreamer takes the video and sound from <a href="/naturecam/guardian/">Guardian</a> and sends them to Djuma’s public and members broadcasts. We use the <a href="https://github.com/datarhei/restreamer">datarhei Restreamer</a> project for this job. It gives operators a preview and a way to check whether each outgoing feed is running.</p>
<h2>Give YouTube a feed it can play reliably</h2>
<p>Sound and picture arrive as a series of small pieces. YouTube needs to know when to play each piece and how to read the picture. Restreamer forwards the existing video and sound without compressing them again. We have tuned the handoff to preserve sound timing and pass along the information YouTube needs to read the video when a source changes.</p>
<h2>Backup feeds when needed</h2>
<p>Each broadcast has a backup feed that can take over during work on Guardian. The two backup senders normally stay off. The public and members broadcasts each use one outgoing stream, so standby feeds do not use extra internet upload capacity. The backups still depend on the same camera and Restreamer, so they cannot cover an outage of either.</p>''',
    ),
    (
        'sentinel', 'Sentinel',
        'Save original camera footage of wildlife sightings for later review and research.',
        '''<h2>Keep the sighting after it has passed</h2>
<p>An animal can cross the waterhole and disappear in seconds. Sentinel continually records the camera feed in short clips. It examines frames for signs of wildlife and saves relevant clips, including footage around a detection that may show how an animal arrived or left.</p>
<h2>Keep the camera’s original footage</h2>
<p>Sentinel records before <a href="/naturecam/guardian/">Guardian</a> can switch to a standby video and before <a href="/naturecam/restreamer/">Restreamer</a> sends anything to YouTube. It keeps the video the camera sent, without re-encoding it or recording from a YouTube player. If the live picture is lost, the recording has a gap instead of showing the standby video as though it were a sighting.</p>
<h2>Make footage useful beyond the live stream</h2>
<p>Saved clips can be replayed and checked frame by frame. Sentinel keeps information about when frames were captured and where the camera was pointing, when those measurements are available. Researchers can also set a recording window that retains all footage received during that time, including clips in which the detector finds nothing. A detection is a prompt to look at the footage; it does not identify an individual animal.</p>''',
    ),
    (
        'guardian', 'Guardian',
        'Keep the broadcast going with a standby video when the live camera feed drops.',
        '''<h2>Give viewers something to see when the camera feed drops</h2>
<p>A camera or its connection can fail for a few seconds or longer. Guardian watches the incoming picture and sound. If the feed stops or becomes too unreliable to use, it switches to a prepared standby video. When the live feed has recovered and Guardian has a clean picture to start from, it switches back.</p>
<h2>Switch without decoding or re-encoding the video</h2>
<p>The camera and the standby video are already compressed. Guardian takes the ready-to-send video and sound from the selected source and lines up their timing so the outgoing broadcast can continue. It does not turn the video back into pixels or compress it again. That saves processing power and avoids the loss of picture quality that another compression pass can introduce.</p>
<h2>Keep the roles separate</h2>
<p>Guardian handles interruptions in the incoming camera feed. <a href="/naturecam/restreamer/">Restreamer</a> takes Guardian’s output and sends it to YouTube. <a href="/naturecam/sentinel/">Sentinel</a> records the camera feed separately, so the standby video stays out of the sighting archive.</p>''',
    ),
]

naturecam_flow = """
<figure class="naturecam-flow">
  <div class="flow-camera"><strong>Djuma Cam</strong><span>Live picture and sound</span></div>
  <div class="flow-branches">
    <section class="flow-branch">
      <h3>Camera control</h3>
      <ol role="list">
        <li class="flow-node"><a href="/naturecam/zoomie-dashboard/">Zoomie dashboard</a><span>Volunteers see the live picture and send camera moves back.</span></li>
        <li class="flow-node"><a href="/naturecam/hosana/">Hosana</a><span>Helps zoomies frame shots and repeat a sequence of views on DjumaCam.</span></li>
      </ol>
    </section>
    <section class="flow-branch">
      <h3>Live broadcast</h3>
      <ol role="list">
        <li class="flow-node"><a href="/naturecam/guardian/">Guardian</a><span>Shows a standby video if the live feed drops.</span></li>
        <li class="flow-node"><a href="/naturecam/restreamer/">Restreamer</a><span>Sends the broadcast to YouTube.</span></li>
        <li class="flow-node flow-destination"><a href="https://www.youtube.com/@djumacam/live">YouTube</a><span>Viewers watch the broadcast.</span></li>
      </ol>
    </section>
    <section class="flow-branch">
      <h3>Sighting recordings</h3>
      <ol role="list">
        <li class="flow-node"><a href="/naturecam/sentinel/">Sentinel</a><span>Records the original camera footage and looks for wildlife.</span></li>
        <li class="flow-node flow-destination"><strong>Sightings archive</strong><span>Selected clips are saved for review and research.</span></li>
      </ol>
    </section>
  </div>
  <figcaption>Sentinel records straight from the camera feed, before Guardian can switch to standby.</figcaption>
</figure>"""
zoomie_film = """
<section class="zoomie-film" id="film" aria-labelledby="film-title">
  <h2 id="film-title">What is a zoomie?</h2>
  <iframe src="https://www.youtube-nocookie.com/embed/a17YWdbRKko?rel=0" title="What is a zoomie? The volunteers behind Djuma Cam" width="1280" height="720" allow="autoplay; encrypted-media; picture-in-picture; web-share" referrerpolicy="strict-origin-when-cross-origin" allowfullscreen></iframe>
  <p>The footage on Djuma Cam is thanks to the zoomies, volunteers around the world who give up their time to watch and steer the camera 24 hours a day. This ten-minute film shows how they share the shifts, how the controls work and how they find and follow animals.</p>
</section>"""
zoomie_screenshot = """
<figure class="zoomie-screenshot">
  <img src="/assets/zoomie-dashboard.jpg" alt="The Djuma Zoomie dashboard showing two birds in the night camera view, with directional and zoom controls on the right." width="1440" height="675">
  <figcaption>The Djuma Zoomie dashboard. The camera view is on the left and the controls are on the right. <a href="/assets/zoomie-dashboard.jpg">View full size</a>.</figcaption>
</figure>"""
page('/naturecam/', 'NatureCam: software for live wildlife cameras',
     'NatureCam helps people operate live wildlife cameras, keep their broadcasts running and save footage of sightings. It began at Djuma in South Africa.', f'''
<section class="hero"><div>
<div class="breadcrumbs"><a href="/">OpenXeroth</a> / NatureCam</div>
<div class="eyebrow">Born at Djuma, South Africa</div>
<h1>Software for live wildlife cameras</h1>
<p class="lead">NatureCam helps people operate a wildlife camera from anywhere, keep its live broadcast running and save footage of animal sightings.</p>
<p>NatureCam began at Djuma Cam, which looks out over Gowrie Dam in the Sabi Sand. Djuma is the only camera NatureCam operates today. The aim is to make the software available to other nature camera teams so they can run their own broadcasts and build records of wildlife where they are.</p>
<div class="actions"><a class="button" href="https://www.youtube.com/@djumacam/live">Watch Djuma Cam live on YouTube <span>↗</span></a><a class="button secondary" href="/djuma-birds/">Listen to bird calls</a></div>
</div>{scene}</section>
<section class="section" id="naturecam"><h2>How NatureCam fits together</h2>{naturecam_flow}</section>
<section class="section"><div class="prose"><h2>From live viewing to research</h2>
<p>A live camera lets people share a view of the waterhole. Saving the footage lets researchers return to a sighting, compare what happened on different days and test tools that could help operators find and follow animals. <a href="/research/">Explore the research</a>.</p>
</div></section>
<section class="section"><div class="prose"><h2>The wider landscape</h2>
<p>Djuma is one of many live nature cameras on YouTube. Landscape follows their audiences every 15 minutes and publishes a monthly report on how many people watched, when they watched and what changed it. <a href="/naturecam/landscape/">Explore Landscape</a>.</p>
</div></section>''', 'NatureCam')

LANDSCAPE_REPORTS = [
    ('/naturecam/landscape/November-2026/', 'November 2026', '1 December 2026',
     'The first monthly report: the end of the bear and polar bear seasons, the last Mara crossings, record WildEarth drives, and the 16 November change to how YouTube counts live viewers.'),
]
page('/naturecam/landscape/', 'Landscape | NatureCam',
     'Landscape follows the audiences of live nature cameras on YouTube and publishes a monthly report on who watched, when, and what changed it.', f'''
<div class="subhero">
<div class="breadcrumbs"><a href="/">OpenXeroth</a> / <a href="/naturecam/">NatureCam</a> / Landscape</div>
<h1>Landscape</h1><p class="lead">How many people watch live nature cameras, when they watch, and what makes the numbers change.</p>
</div>
<article class="article">
<h2>What we follow</h2>
<p>Djuma Cam shares YouTube with live cameras at safari waterholes, eagle and osprey nests, seabird colonies, bear rivers, reefs and zoos around the world. Landscape follows the live broadcasts on the YouTube channels of 28 camera operators and networks, from Africam, WildEarth and NamibiaCam to Explore.org. In November 2026 those channels carried 378 live broadcasts.</p>
<h2>How we measure</h2>
<p>Every 15 minutes we read the number YouTube shows under each live broadcast: how many people are watching at that moment. We have read it since 7 July 2026. We also record each channel’s subscribers and total views once a day. These are public figures. We do not see YouTube’s private analytics, how long people watch, or who they are.</p>
<p>Audiences rise and fall with the time of day and the day of the week, so we compare like with like: the same hour on the same weekday in two periods. When an audience changes, we look for the cause in what happened on camera and around it, from the operators’ own posts to news reports, weather records and changes YouTube makes. A cause is reported only when a dated public source supports it.</p>
<p>From 16 November 2026 YouTube’s live viewer count also includes its estimate of extra people watching together on a television. The reports account for that change.</p>
<h2>Monthly reports</h2>
<ul>{''.join(f'<li><a href="{path}">{name}</a>, published {published}. {summary}</li>' for path, name, published, summary in LANDSCAPE_REPORTS)}</ul>
</article>''', 'NatureCam')


# Start with a still comparison. The controls appear only if the script runs.
def shot_view(label, box):
    return f'''<div><strong>{label}</strong>
<svg viewBox="{box}" role="img" aria-label="{label}, an illustrated view of the waterbuck at the dam">
  <image href="/assets/gowrie.svg" width="960" height="400"/>
</svg></div>'''


comparison = f'''
<figure class="shot-demo" aria-labelledby="shot-caption">
  <div class="shot-views">
    {shot_view('The zoomie’s recording', '414.55 98.18 290.91 163.64')}
    {shot_view('Hosana’s camera move', '311.33 106.84 394.03 221.64')}
  </div>
  <div class="shot-controls" hidden>
    <button type="button">Play from start</button>
    <input type="range" min="0" max="8" step="0.01" value="4.5" aria-label="Time into the camera move">
    <span class="shot-time"></span>
  </div>
  <figcaption id="shot-caption">Watch the waterbuck’s feet as the lens zooms in. In this eight-second illustration, Hosana starts tilting earlier to keep the whole animal in view.</figcaption>
</figure>'''

hosana_story = """
<section class="hosana-story" aria-labelledby="little-chief">
  <img src="/assets/hosana.png" width="600" height="697" alt="Ink illustration of a leopard’s face" />
  <div>
    <div class="eyebrow">Djuma Private Game Reserve · South Africa</div>
    <h2 id="little-chief">The Little Chief</h2>
    <p>In February 2016, people watching a live safari saw two leopard cubs just hours after they were born on Djuma. Their mother was Karula. The cubs were Xongile and her brother Hosana, whose name means “the Little Chief”.</p>
    <p>When Karula disappeared the following year, Hosana had to learn to hunt for himself. Guide <a href="https://africageographic.com/?p=149869">Jamie Paterson remembers</a> him trying his luck with terrapins. People around the world watched him grow into a skilled hunter.</p>
    <p>While Hosana watched the dam, DjumaCam often watched him. At 10 pm on 15 July 2018, the camera caught him <a href="https://www.youtube.com/watch?v=8Li8_wpTt0A">ambushing an impala</a>.</p>
    <p>Today, the volunteers who operate DjumaCam are known as zoomies. They choose where to look and how long to linger. Hosana helps them move smoothly between those views and repeat a favourite sequence.</p>
    <nav class="hosana-links" aria-label="Explore Hosana"><a href="#patterns">See a camera pattern</a><a href="#practice">Try the controls</a></nav>
  </div>
</section>
<section id="patterns" aria-labelledby="pattern-title">
<h2 id="pattern-title">One shot, two ways</h2>
<p>A zoomie pans across the dam, zooms in and tilts down to frame a waterbuck. Hosana takes the same eight seconds and blends those movements into one. Play the comparison or drag the slider to see how the framing changes.</p>
"""
practice_scene = (ROOT/'assets/gowrie.svg').read_text().replace('0 0 960 400','160 20 640 360')
practice = f"""
<section id="practice" aria-label="Practise camera controls">
<div class="eyebrow">Practice view</div>
<h2>Try framing a waterbuck</h2>
<p>Zoomies use these gestures directly on the live picture in the <a href="https://cam.djuma.com/">zoomie dashboard</a>. Try them on the illustration below. It leaves DjumaCam untouched.</p>
<div class="practice-grid">
<div class="practice-view">{practice_scene}<div class="boundary" hidden></div><div class="selection" hidden></div><span class="pin" hidden></span></div>
<div class="practice-guide">
<p><strong>Click to point</strong>Click or tap a spot to bring it to the centre.</p>
<p><strong>Draw to frame</strong>Drag a box around the view you want. Release to move closer.</p>
<p><strong>Double-click to follow</strong>Double-click or double-tap the waterbuck’s head. Watch the dot. The camera holds until the dot leaves the middle box.</p>
</div></div>
<div class="practice-tools"><button type="button" data-action="reset">Reset view</button>
<button type="button" data-action="stop">Stop</button>
<output aria-live="polite">Ready to practise</output></div>
<p class="fine">To stop following, move the camera yourself, press Escape or use Stop. If Hosana loses sight of the detail, double-click it again.</p>
</section>
"""
for slug, name, summary, content in NATURECAM_COMPONENTS:
    component_links = ' · '.join(
        f'<a href="/naturecam/{other_slug}/">{other_name}</a>'
        for other_slug, other_name, _, _ in NATURECAM_COMPONENTS if other_slug != slug
    )
    demo = slug == 'hosana'
    figure = hosana_story + comparison + "</section>" + practice if demo else zoomie_film + zoomie_screenshot if slug == 'zoomie-dashboard' else ''
    page(f'/naturecam/{slug}/', f'{name} | NatureCam', summary, f'''
<div class="subhero">
<div class="breadcrumbs"><a href="/">OpenXeroth</a> / <a href="/naturecam/">NatureCam</a> / {name}</div>
<h1>{name}</h1><p class="lead">{summary}</p>
</div>{figure}
<article class="article">{content}
<h2>Other NatureCam components</h2><nav aria-label="Other NatureCam components">{component_links}</nav>
</article>''', 'NatureCam',
         extra_script='<script type="module" src="/assets/hosana.js"></script>' if demo else '',
         extra_css='<link rel="stylesheet" href="/assets/hosana.css">' if demo else '')

page('/research/acoustic-re-id-research/','Can AI be used to identify individual animals accurately?', 'Plain-English guide to our acoustic re-identification research, with the full paper, source code, dataset and model links.', f'''
<div class="subhero"><div class="breadcrumbs"><a href="/">OpenXeroth</a> / <a href="/research/">Research</a> / Acoustic re-identification</div><div class="eyebrow">Acoustic re-identification research</div><h1>Can AI be used to identify <br><em>individual animals accurately?</em></h1><p class="lead">Previous studies suggest AI can recognise individual animals from their calls. We found that recording conditions and the way recordings are divided for testing can inflate that apparent accuracy. Our study examines how much the background, microphone and recording session contribute to the result.</p><div class="actions"><a class="button" href="{preprint}">Read the bioRxiv preprint <span>↗</span></a><a class="button secondary" href="{repo}">Explore the code <span>↗</span></a></div></div><div class="stats"><div class="stat"><span class="big-number">9</span><small>species · eight birds and one bat</small></div><div class="stat"><span class="big-number">13</span><small>datasets evaluated</small></div><div class="stat"><span class="big-number">36</span><small>neural-network models, compared with two simple reference methods</small></div></div>
<section class="section prose"><div class="eyebrow">The question</div><h2>What could individual recognition make possible?</h2><p>Following the same animal over time could help researchers study survival, movement, social relationships and responses to environmental change. Recognising a familiar caller could extend that record beyond what a camera can see, with less need to catch, tag or disturb animals.</p><p>Earlier studies have approached this with machine learning (ML): computers learn patterns from labelled recordings and use them to suggest which animal made a new call. The promise is considerable, but a useful system must recognise an animal in a different session, with a different background, and when unfamiliar animals arrive.</p><p>Imagine recognising a friend on the phone. Their voice should remain familiar when they call from a busy street or a different handset. In animal recordings, a microphone or background can instead become an accidental name tag. We tested how much that affects the evidence for individual recognition.</p></section>
<figure class="research-visual"><div><span class="number">What goes into a recording?</span><div class="visual-components"><span>Animal’s voice</span><b>+</b><span>Background</span><b>+</b><span>Microphone &amp; session</span></div><div class="visual-arrow" aria-hidden="true">↓</div><div class="visual-result">An AI identity prediction</div></div><figcaption>A good test asks which part of the recording supports the prediction. This is a conceptual diagram, not measured data.</figcaption></figure>
<section class="section"><div class="eyebrow">What we tested</div><h2>Four ways to check<br>if the computer got it right.</h2><article class="finding"><span class="num">01</span><div><h3>Change the recording session.</h3><p>The unit being divided matters. Training on some of Monday’s calls and testing on other calls from Monday can share background and recording conditions. Training on Monday and testing on Tuesday asks whether the model recognises the bird in a new session. We compared these designs using the same recordings and the same training and test counts for each bird. Across 18 comparisons, three species and ten fixed random splits, randomly dividing individual clips raised measured accuracy by 20–51 percentage points. That higher score does not show improved recognition on a new day. Whole sessions can themselves be assigned randomly while keeping their clips separate.</p></div></article><article class="finding"><span class="num">02</span><div><h3>Take the animal’s voice away.</h3><p>Could the system still predict the assigned identity from background alone? For chiffchaff recordings within a year, ordinary accuracy was 73.7% from backgrounds versus 76.5% from calls. Giving every bird equal weight produces balanced accuracies of 71.4% and 79.1%. The background result remains substantial, although the two scores are not equivalent. A high score can carry information about the recording context as well as the animal.</p></div></article><article class="finding"><span class="num">03</span><div><h3>Hold the microphone and recording constant.</h3><p>Where several animals shared a recording, we could ask whether the model distinguished them beyond that shared context. Of three datasets with this stronger test, only one zebra finch dataset gave clear evidence of identity information beyond the recording. Timing is also a limitation: the two BirdPark datasets contain no same-bird pairs from different recordings within seven days. They cannot provide a same-day check that separates recording changes from changes over time.</p></div></article><article class="finding"><span class="num">04</span><div><h3>Let strangers arrive.</h3><p>In nature, a caller may be an animal the system has never met. We set an acceptance threshold using separate unfamiliar animals, targeting no more than one in ten strangers. We then tested two ways of making a match: comparing a call with each familiar bird’s average sound profile, or with its closest individual training call. On wild datasets separated by session, the highest median proportion of familiar calls accepted and correctly named rose from 37% with average profiles to 46% with nearest-call matching. These maxima came from little owl with four enrolled birds, across 36 networks and two scoring methods. They describe the tested methods, not limits on what future models can achieve. The median is over different assignments of birds to test roles, and measures calls rather than individual animals. Actual stranger acceptance could exceed the target; using more calibration strangers did not consistently solve this.</p></div></article><p class="fine">These are specific benchmark results, not forecasts of Djuma performance. See the paper for uncertainty intervals, dataset qualifications and the complete comparisons.</p></section>
<section class="section prose"><div class="eyebrow">The study at a glance</div><h2>Four checks, with their limits.</h2><figure><a href="/papers/graphical-abstract-v10.pdf"><img src="/assets/graphical-abstract-v10.png" alt="Study summary: random clip splits raise measured accuracy; background predicts assigned identity; timing limits shared-recording tests; open-set results depend on scoring and calibration." width="3200" height="1800" style="display:block;width:100%;height:auto"></a><figcaption><a href="/papers/graphical-abstract-v10.pdf">Download the illustrated summary · PDF</a>. Read <a href="{repo}/tree/main/docs/review-sensitivity">the complete follow-up results and limitations</a>.</figcaption></figure><p>One further limitation remains: the added-background experiment used a single fixed assignment of background donors. Testing several donor assignments would be a separate robustness experiment.</p></section>
<section class="section"><div class="feature"><div><div class="eyebrow">Why it matters</div><h2>Better tests.<br>More trustworthy tools.</h2></div><div><p>We found no neural network that won on every dataset. Choosing a different internal layer also changed the rankings. The useful lesson is to test the entire recognition process against the conditions it will actually face.</p><p>For NatureCam and Hosana, that means treating individual identity as a claim to validate. Today’s BirdNET-Cloud detections at Djuma are species suggestions. They do not establish how many individual birds are present.</p><div class="notice">The study uses existing published datasets. It does not use Djuma Cam audio as a benchmark or demonstrate a working individual bird recogniser at Djuma.</div></div></div></section>
<section class="section"><div class="eyebrow">Read the paper. Inspect the methods.</div><h2>The work is here to explore.</h2><div class="paper-box"><span class="tag">bioRxiv preprint · Version 1</span><h3 style="margin-top:20px">Recording context and data splitting can inflate acoustic re-identification accuracy across species and studies</h3><p>Graham Wallington &amp; Jackie Lighten · Xeroth AI Limited</p><div class="actions"><a class="button" href="{preprint}">Read on bioRxiv ↗</a><a class="button secondary" href="/papers/acoustic-re-id-v10.pdf">Author manuscript · PDF ↓</a><a class="button secondary" href="/papers/supporting-information-v10.pdf">Supporting information · PDF ↓</a></div><p style="margin-top:22px">This paper is now available as a bioRxiv preprint. It has not been peer reviewed. Preprint DOI: <a href="{preprint_doi}">10.64898/2026.10.08.757537</a>. The verification audit reproduced the reported error rates and checked all 224 original result files against their archive copies. The review follow-up adds 194 independently archived outputs covering matched splits, alternative scoring, calibration size and timing controls. Software and a separate evidence bundle are archived with permanent DOI links. Recordings, model weights and real identity annotations remain subject to their original publishers’ terms.</p><p>The paper and original evidence documentation use <a href="https://creativecommons.org/licenses/by-nc/4.0/">CC BY-NC 4.0</a>: share and adapt with credit for non-commercial use. The software retains its Apache 2.0 licence. Xeroth AI Limited funded the research; both authors are company officers and shareholders.</p></div><div class="grid3" style="margin-top:22px"><article class="card"><h3>Source code</h3><p>Analysis methods, model adapters, controls and software tests.</p><a class="link" href="{repo}">Open the public repository ↗</a><br><a class="link" href="https://doi.org/10.5281/zenodo.23167850">Archived software · DOI ↗</a></article><article class="card"><h3>Datasets &amp; models</h3><p>Original publishers, model registries and their separate licence terms.</p><a class="link" href="{repo}/blob/main/docs/datasets.md">Find the datasets ↗</a><br><a class="link" href="{repo}/blob/main/docs/models.md">Find the models ↗</a></article><article class="card"><h3>Reproducibility</h3><p>How to verify the software, source provenance and what a numerical rerun still requires.</p><a class="link" href="{repo}/blob/main/docs/reproduction.md">Read the reproduction guide ↗</a><br><a class="link" href="https://doi.org/10.5281/zenodo.23174588">Evidence bundle · DOI ↗</a></article></div></section>''','Research')
page('/research/platonic-views/', 'Platonic Views: do separate AI models learn the same picture of the world?',
     'Plain-English guide to the Platonic Representation Hypothesis, world models and our research on how far a radar model and a camera model, trained apart, come to agree.',
     (Path(__file__).resolve().parents[1] / 'research' / 'platonic-views' / 'page.html').read_text(), 'Research')
for path,mode,title,lead in [('/djuma-birds/','feed','Who’s calling at Djuma?','Listen to the birdsong around Gowrie Dam. Explore the latest species suggestions from Djuma Cam, in partnership with BirdNET-Cloud.'),('/djuma-birds/species/','species','A closer listen.','Explore this species’ detection history at Djuma Cam.'),('/djuma-birds/call/','call','One call. A moment in the bush.','An individual detection from Djuma Cam’s soundscape.')]:
    page(path,title,'Public BirdNET-Cloud species detections from Djuma Cam. Latest calls, species histories and individual detection records.',f'''<div id="birds-app" data-mode="{mode}"><div class="subhero"><div class="breadcrumbs"><a href="/">OpenXeroth</a> / <a href="/djuma-birds/">Djuma birds</a></div><div class="eyebrow">Djuma Cam × BirdNET-Cloud</div><h1 id="bird-title">{title}</h1><p class="lead" id="bird-lead">{lead}</p><div class="status" id="feed-status" role="status">Connecting to the detection feed…</div></div><div class="notice">These are automated species suggestions, not confirmed sightings or individual identities. Confidence is a model score, not the probability that a suggestion is correct. Times below are South African Standard Time (UTC+2).</div><div id="bird-content" aria-busy="true"><p class="loading">Loading the soundscape…</p></div></div><section class="section"><div class="prose"><h2>About these detections.</h2><p>One bird may produce many detections, and more than one bird may be present in a clip. Detection totals are not counts of animals. The feed refreshes every 60 seconds; upstream processing and interruptions can delay new records.</p><p><a href="https://birdnetcloud.com/s/djuma-cam-b1610b">Visit Djuma on BirdNET-Cloud ↗</a> · <a href="https://www.youtube.com/@djumacam">Watch Djuma Cam ↗</a></p><a class="link" href="/research/acoustic-re-id-research/">Why recognising individuals is harder ↗</a></div></section>''','Djuma birds',True)

import re
import json
from datetime import date
ARTICLES = Path(__file__).resolve().parents[1] / 'research' / 'articles'


def long_date(iso):
    d = date.fromisoformat(iso)
    return f'{d.day} {d:%B %Y}'


def read_article(folder):
    """research/articles/<slug>/article.md: front matter, then '# Title', then the lead paragraph and the body."""
    text = (folder / 'article.md').read_text()
    head, body = text.split('\n---\n', 1)
    meta = dict(line.split(': ', 1) for line in head.removeprefix('---\n').splitlines())
    body = body.lstrip('\n')
    assert body.startswith(f"# {meta['title']}\n"), folder
    lead, rest = body.split('\n', 1)[1].lstrip('\n').split('\n\n', 1)
    chart = folder / 'chart.json'
    return {**meta, 'kind': 'Article', 'path': f'/research/{folder.name}/', 'lead': lead, 'body': rest,
            'folder': folder, 'chart': json.loads(chart.read_text()) if chart.exists() else None}


# Papers have hand-written guide pages above. Articles are every folder in research/articles/.
PAPERS = [
    {'path': '/research/platonic-views/', 'kind': 'Research · preprint, DOI 10.5281/zenodo.25522151', 'date': '2026-12-21',
     'title': 'Platonic Views: do separate AI models learn the same picture of the world?',
     'summary': 'The Platonic Representation Hypothesis, world models and why they differ from chatbots, the recent theorem, and our own measurements: a radar model and a camera model trained apart find the same place eight times as often when each learned from two dates of a place, and a network trained on matched pairs scores about twice as high against the same finished models. With the full paper.'},
    {'path': '/research/acoustic-re-id-research/', 'kind': 'Paper · bioRxiv preprint, not peer reviewed', 'date': '2026-10-09',
     'title': 'Can AI be used to identify individual animals accurately?',
     'summary': 'How recording conditions and the way recordings are divided for testing inflate the accuracy of AI that recognises individual animals from their calls, tested across nine species and 13 datasets. Plain-English guide, paper, code and evidence.'},
]
RESEARCH = sorted(PAPERS + [read_article(f) for f in sorted(ARTICLES.iterdir()) if f.is_dir()], key=lambda r: r['date'], reverse=True)


def chart_svg(chart):
    rows = [(r['label'], r['source'], r['shared_context'], r['kept_apart'], r['chance']) for r in chart['rows']]
    w, left, right, row_h, top = 520, 40, 492, 78, 10
    x = lambda v: left + (right - left) * v / 100
    bottom = top + len(rows) * row_h
    gaps = [leaky - proper for _, _, leaky, proper, _ in rows]
    title = f'Same model, two tests: the leaky test scores {round(min(gaps))} to {round(max(gaps))} points higher'
    out = [f'<svg viewBox="0 0 {w} {bottom + 34}" role="img" aria-labelledby="effect-title" class="effect-chart"><title id="effect-title">{escape(title)}</title>']
    for t in (0, 25, 50, 75, 100):
        out.append(f'<line x1="{x(t):.1f}" y1="{top + 26}" x2="{x(t):.1f}" y2="{bottom - 4}" class="c-grid"/><text x="{x(t):.1f}" y="{bottom + 18}" text-anchor="middle" class="c-note">{t}%</text>')
    for i, (label, src, leaky, proper, chance) in enumerate(rows):
        y = top + i * row_h
        cy = y + 52
        out.append(f'<text x="0" y="{y + 14}" class="c-label">{escape(label)}<tspan class="c-src"> · {escape(src)}</tspan></text>')
        out.append(f'<line x1="{x(proper):.1f}" y1="{cy}" x2="{x(leaky):.1f}" y2="{cy}" class="c-bar"/>')
        if chance is not None:
            out.append(f'<line x1="{x(chance):.1f}" y1="{cy - 11}" x2="{x(chance):.1f}" y2="{cy + 11}" class="c-chance"/>')
        out.append(f'<circle cx="{x(proper):.1f}" cy="{cy}" r="7" class="c-proper"><title>{escape(label)}: {proper:g}% with sessions, sites or blocks kept apart</title></circle>')
        out.append(f'<circle cx="{x(leaky):.1f}" cy="{cy}" r="7" class="c-leaky"><title>{escape(label)}: {leaky:g}% with shared context</title></circle>')
        out.append(f'<text x="{x(proper) - 12:.1f}" y="{cy + 5}" text-anchor="end" class="c-value">{proper:g}</text>')
        if leaky < 88:
            out.append(f'<text x="{x(leaky) + 12:.1f}" y="{cy + 5}" class="c-value">{leaky:g}</text>')
        else:
            out.append(f'<text x="{x(leaky):.1f}" y="{cy - 14}" text-anchor="middle" class="c-value">{leaky:g}</text>')
    out.append('</svg>')
    legend = ('<p class="chart-legend"><span><i class="k-leaky"></i>test shares a session, site or time block with training</span>'
              '<span><i class="k-proper"></i>kept apart</span><span><i class="k-chance"></i>chance</span></p>')
    return f'<figure class="chart-figure"><p class="chart-title">{escape(title)}</p>{legend}{"".join(out)}<figcaption>{escape(chart['caption'])}</figcaption></figure>'


LINK = re.compile(r'\[([^\]]+)\]\((<[^>]+>|[^)\s]+)\)|\*\*(.+?)\*\*')


def inline(t):
    out, pos = [], 0
    for m in LINK.finditer(t):
        out.append(escape(t[pos:m.start()], quote=False))
        if m.group(1) is not None:
            out.append(f'<a href="{escape(m.group(2).strip("<>"))}">{inline(m.group(1))}</a>')
        else:
            out.append(f'<strong>{inline(m.group(3))}</strong>')
        pos = m.end()
    out.append(escape(t[pos:], quote=False))
    return ''.join(out)


def slug(t):
    return re.sub(r'[^a-z0-9]+', '-', t.lower()).strip('-')


def markdown_html(md, chart=None, folder=None):
    html, refs = [], False
    for block in [b.strip('\n') for b in re.split(r'\n\s*\n', md) if b.strip()]:
        lines = block.split('\n')
        if block == '<!-- chart -->':
            html.append(chart_svg(chart))
        elif m := re.fullmatch(r'<!-- figure: ([a-z0-9-]+) -->', block):
            html.append((folder / f'{m.group(1)}.html').read_text().strip())
        elif m := re.fullmatch(r'!\[([^\]]*)\]\(([^)\s]+)\)', block):
            html.append(f'<figure class="chart-figure"><img src="{escape(m.group(2))}" alt="{escape(m.group(1))}" loading="lazy"></figure>')
        elif block.startswith('### '):
            text = block[4:].strip()
            html.append(f'<h3 id="{slug(text)}">{inline(text)}</h3>')
        elif block.startswith('## '):
            text = block[3:].strip()
            refs = text == 'Sources'
            html.append(f'<h2 id="{slug(text)}">{inline(text)}</h2>')
        elif all(l.startswith('|') for l in lines):
            rows = [[c.strip() for c in l.strip().strip('|').split('|')] for l in lines if not re.fullmatch(r'\|[\s\-:|]+\|', l.strip())]
            head = ''.join(f'<th scope="col">{inline(c)}</th>' for c in rows[0])
            body = ''.join('<tr>' + ''.join(f'<td>{inline(c)}</td>' for c in r) + '</tr>' for r in rows[1:])
            html.append(f'<div class="table-wrap"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>')
        elif all(l.startswith('- ') for l in lines):
            items = ''.join(f'<li>{inline(l[2:])}</li>' for l in lines)
            html.append(('<ul class="refs">' if refs else '<ul>') + items + '</ul>')
        elif all(re.match(r'\d+\. ', l) for l in lines):
            html.append('<ol>' + ''.join(f'<li>{inline(l.split(". ", 1)[1])}</li>' for l in lines) + '</ol>')
        else:
            html.append(f'<p>{inline(" ".join(l.strip() for l in lines))}</p>')
    return ''.join(html)


def research_card(r):
    return (f'<article class="paper-box research-item"><p class="research-meta"><span class="tag">{escape(r["kind"])}</span>'
            f'<time datetime="{r["date"]}">{long_date(r["date"])}</time></p><h3><a href="{r["path"]}">{escape(r["title"])}</a></h3>'
            f'<p>{escape(r["summary"])}</p><a class="link" href="{r["path"]}">Read it ↗</a></article>')


page('/research/', 'Research', 'Xeroth’s AI research papers and articles, with sources, code and data.',
     '<div class="subhero"><div class="breadcrumbs"><a href="/">OpenXeroth</a> / Research</div><div class="eyebrow">OpenXeroth research</div>'
     '<h1>Research papers<br><em>and articles.</em></h1><p class="lead">Xeroth’s research on artificial intelligence. '
     'Papers link to their code, data and evidence. Articles link to every source they cite.</p></div>'
     f'<section class="section research-list">{"".join(research_card(r) for r in RESEARCH)}</section>', 'Research')

PV = Path(__file__).resolve().parents[1] / 'research' / 'platonic-views'


def paper_page(name, path, kind, description, links):
    """research/platonic-views/<name>.md: '# Title', the date line, the authors, then the text. Figures are
    ![Figure N](figures/...) and are served from /research/platonic-views/figures/. The page also serves the
    Markdown beside it, whose figure paths resolve to the same files."""
    text = (PV / f'{name}.md').read_text()
    title, authors, body = text.split('\n\n', 2)
    title = title.removeprefix('# ')
    body = body.replace('](figures/', '](/research/platonic-views/figures/')
    page(path, title, description,
         f'<div class="subhero"><div class="breadcrumbs"><a href="/">OpenXeroth</a> / <a href="/research/">Research</a> / <a href="/research/platonic-views/">Platonic Views</a> / {kind}</div>'
         f'<div class="eyebrow">{kind} · preprint</div><h1 class="paper-title">{escape(title)}</h1>'
         f'<p class="fine">{escape(authors)}</p>'
         f'<div class="notice">Preprint published on Zenodo, DOI <a href="https://doi.org/10.5281/zenodo.25522151">10.5281/zenodo.25522151</a>. {links}</div></div>'
         f'<article class="article paper">{markdown_html(body)}</article>', 'Research')
    (ROOT / 'research' / 'platonic-views' / f'{name}.md').write_text(text)


paper_page('paper', '/research/platonic-views/paper/', 'Paper',
           'The full text of the Platonic Views paper: methods, every result with its interval, and where the code and result files are.',
           '<a href="/research/platonic-views/">Read the plain-English guide</a>, the <a href="/research/platonic-views/supplementary/">Supplementary Information</a>, '
           'or download the paper as <a href="/research/platonic-views/paper.pdf">PDF</a> or <a href="/research/platonic-views/paper.md">Markdown</a>.')
paper_page('supplementary', '/research/platonic-views/supplementary/', 'Supplementary Information',
           'The Supplementary Information of the Platonic Views paper: every setting, every model trained and scored, and the further checks.',
           '<a href="/research/platonic-views/paper/">Read the paper</a>, or download the Supplementary Information as '
           '<a href="/research/platonic-views/supplementary.pdf">PDF</a> or <a href="/research/platonic-views/supplementary.md">Markdown</a>.')

for r in RESEARCH:
    if r['kind'] != 'Article':
        continue
    body = markdown_html(r['body'], r['chart'], r['folder'])
    page(r['path'], r['title'], r['summary'],
         f'<div class="subhero"><div class="breadcrumbs"><a href="/">OpenXeroth</a> / <a href="/research/">Research</a> / Article</div>'
         f'<div class="eyebrow">Article</div><h1>{escape(r["title"])}</h1><p class="lead">{inline(r["lead"])}</p>'
         f'<p class="fine">By {escape(r["author"])} · <time datetime="{r["date"]}">{long_date(r["date"])}</time></p></div>'
         f'<article class="article">{body}</article>', 'Research')
(ROOT/'404.html').write_text('<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Page not found · OpenXeroth</title><link rel="stylesheet" href="/assets/site.css"><main class="wrap subhero"><h1>Off the trail.</h1><p>We could not find that page.</p><a class="button" href="/">Return to OpenXeroth</a></main></html>')
(ROOT/'robots.txt').write_text('User-agent: *\nAllow: /\nDisallow: /api/\nSitemap: https://open.xeroth.ai/sitemap.xml\n')
(ROOT/'sitemap.xml').write_text('<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'+''.join(f'<url><loc>https://open.xeroth.ai{p}</loc></url>' for p in ['/','/naturecam/','/djuma-birds/','/research/']+[f'/naturecam/{slug}/' for slug, _, _, _ in NATURECAM_COMPONENTS]+['/naturecam/landscape/']+[r[0] for r in LANDSCAPE_REPORTS]+[r['path'] for r in RESEARCH]+['/research/platonic-views/paper/', '/research/platonic-views/supplementary/'])+'</urlset>')
