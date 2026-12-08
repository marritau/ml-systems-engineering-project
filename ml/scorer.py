import hashlib
import json
from pathlib import Path

import joblib
import sklearn


class Scorer:
    def __init__(self, directory):
        directory = Path(directory)
        self.manifest = json.loads((directory / "manifest.json").read_text())
        if self.manifest["sklearn_version"] != sklearn.__version__:
            raise ValueError("Model and runtime sklearn versions differ")
        path = directory / "pipeline.joblib"
        if hashlib.sha256(path.read_bytes()).hexdigest() != self.manifest["sha256"]:
            raise ValueError("Model checksum mismatch")
        # Load only the trusted artifact shipped with this repository.
        self.pipeline = joblib.load(path)
        self.threshold = self.manifest["threshold"]
        self.version = self.manifest["model_version"]

    def predict(self, texts):
        if any(not isinstance(t, str) or not t.strip() or len(t) > 2000 for t in texts):
            raise ValueError("Expected nonblank texts of at most 2000 characters")
        if not texts:
            return []
        scores = self.pipeline.predict_proba(texts)[:, list(self.pipeline.classes_).index(1)]
        return [
            {
                "label": "spam" if p >= self.threshold else "ham",
                "score": float(p),
                "threshold": self.threshold,
                "model_version": self.version,
            }
            for p in scores
        ]
