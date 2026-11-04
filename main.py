from fastapi import FastAPI 

app = FastAPI()

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/")
def welcome():
    return {"message":"functional"}

@app.get("/greet")
def greet(name: str = "Guest"):
    return {"message":f"Hello! {name}"}