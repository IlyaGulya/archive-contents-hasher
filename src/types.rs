#[derive(Clone, Debug)]
pub struct Job {
    pub path: String,
    pub off: u64,
    pub size: u64,
}

#[derive(Debug)]
pub struct Rec {
    pub path: String,
    pub size: u64,
    pub hash_hex: String,
}

#[derive(Clone, Debug)]
pub struct MemJob {
    pub path: String,
    pub data: Vec<u8>,
}
