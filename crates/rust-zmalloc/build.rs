fn main() {
   println!("cargo::rustc-check-cfg=cfg(zmalloc_pthread_inject)");
   println!("cargo::rustc-cfg=zmalloc_pthread_inject");
}
