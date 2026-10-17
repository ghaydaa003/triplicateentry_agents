"""Runs the whole Milestone 1 pipeline in order. Owner: Ghaydaa (Team Lead).
Filled in step by step as each module is finished."""
import argparse

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--load-postgres", action="store_true")
    args = ap.parse_args()
    print("pipeline skeleton OK; modules not wired in yet")

if __name__ == "__main__":
    main()
