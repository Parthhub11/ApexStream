import subprocess
import sys
import os

def check_and_install_dependencies():
    print("Checking dependencies...")
    try:
        import fastapi
        import uvicorn
        import numpy
        import scipy
        import websockets
        print("All dependencies are already installed.")
    except ImportError:
        print("Missing dependencies. Installing from requirements.txt...")
        try:
            subprocess.check_call([sys.executable, "-m", "pip", "install", "-r", "requirements.txt"])
            print("Dependencies installed successfully.")
        except subprocess.CalledProcessError as e:
            print(f"Error installing dependencies: {e}")
            sys.exit(1)

if __name__ == "__main__":
    check_and_install_dependencies()
    
    # Ensure uvicorn runs backend.main:app
    print("Starting ApexStream Edge Server on http://127.0.0.1:8000 ...")
    try:
        # Run uvicorn. We disable reload for stability or enable it. Let's enable reload in dev.
        subprocess.run([sys.executable, "-m", "uvicorn", "backend.main:app", "--host", "127.0.0.1", "--port", "8000", "--reload"])
    except KeyboardInterrupt:
        print("\nServer stopped.")
