import os, json
os.environ["MODELSCOPE_CACHE"] = r"<项目目录>\.whisper\models"
from funasr.download.download_from_hub import download_model
kw = download_model(model="iic/SenseVoiceSmall", trust_remote_code=True)
print("MODEL_KEY=", repr(kw.get("model")))
print("MODEL_PATH=", repr(kw.get("model_path")))
print("HAS_CONFIG=", kw.get("config"))
print("INIT=", kw.get("init_param"))
from funasr.register import tables
print("REG_HAS_SENSEVOICE=", "SenseVoiceSmall" in tables.model_classes)
print("REG_KEYS_SAMPLE=", [k for k in tables.model_classes if "ense" in k][:5])
