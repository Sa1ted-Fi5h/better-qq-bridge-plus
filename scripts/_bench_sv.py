import sys, os, time, json
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '.whisper', 'funasr-libs')))
import torch
torch.set_num_threads(min(8, os.cpu_count() or 4))
import librosa
from funasr import AutoModel
d = {}
t0 = time.time()
model = AutoModel(model=r"E:\dsh-models\SenseVoiceSmall", trust_remote_code=True, disable_update=True, disable_pbar=True, device="cpu")
d["load_s"] = round(time.time()-t0, 2)
wav, _ = librosa.load(r"<项目目录>\TTS\Drama3生成的中文样本.wav", sr=16000, mono=True)
t1 = time.time()
r1 = model.generate(input=wav, cache={}, language="auto", use_itn=True, batch_size_s=60, merge_vad=True, merge_length_s=15)
d["infer1_s"] = round(time.time()-t1, 2)
t2 = time.time()
r2 = model.generate(input=wav, cache={}, language="auto", use_itn=True, batch_size_s=60, merge_vad=True, merge_length_s=15)
d["infer2_s"] = round(time.time()-t2, 2)
d["audio_s"] = round(len(wav)/16000, 2)
d["ncpu"] = os.cpu_count()
open(r"<工作区目录>\_bench.json", "w", encoding="utf-8").write(json.dumps(d, ensure_ascii=False))
