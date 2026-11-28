use core::fmt;

use std::io;

use io::BufRead;

use arrow::compute::max;
use arrow::compute::min;

use arrow::datatypes::DataType;

use arrow::array::ArrayRef;
use arrow::array::AsArray;
use arrow::array::RecordBatch;

use arrow::array::Int32Array;

use arrow_ipc::reader::StreamReader;

pub fn ints2min(i: &Int32Array) -> Option<i32> {
    min(i)
}

pub fn ints2max(i: &Int32Array) -> Option<i32> {
    max(i)
}

pub fn aref2ints(aref: &ArrayRef) -> Option<&Int32Array> {
    aref.as_primitive_opt()
}

pub fn rbat2aref(rbat: &RecordBatch, colix: usize) -> Option<&ArrayRef> {
    let colcnt: usize = rbat.num_columns();
    if colix < colcnt {
        return Some(rbat.column(colix));
    }
    None
}

pub fn rbat2ints(rbat: &RecordBatch, colix: usize) -> Option<&Int32Array> {
    let oaref: Option<&ArrayRef> = rbat2aref(rbat, colix);
    let aref: &ArrayRef = oaref?;
    aref2ints(aref)
}

pub struct IntsStat {
    pub min: Option<i32>,
    pub max: Option<i32>,
    pub cnt: usize,
}

impl IntsStat {
    pub fn from_arr(i: &Int32Array) -> Self {
        let min: Option<i32> = ints2min(i);
        let max: Option<i32> = ints2max(i);
        let cnt: usize = i.len();
        Self { min, max, cnt }
    }
}

impl fmt::Display for IntsStat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let omin: Option<i32> = self.min;
        let omax: Option<i32> = self.max;
        let cnt: usize = self.cnt;
        match (omin, omax) {
            (Some(min), Some(max)) => write!(f, "cnt:{cnt}\tmin:{min}\tmax:{max}"),
            _ => write!(f, "cnt:{cnt}\tmin/max:N/A"),
        }?;
        Ok(())
    }
}

pub fn ibat2stats2sink<I, S>(ibat: I, colix: usize, mut sink: S) -> Result<(), io::Error>
where
    I: Iterator<Item = Result<RecordBatch, io::Error>>,
    S: FnMut(&IntsStat) -> Result<(), io::Error>,
{
    for rslt in ibat {
        let rbat: RecordBatch = rslt?;
        let oints: Option<&Int32Array> = rbat2ints(&rbat, colix);
        let Some(ints) = oints else {
            let oaref: Option<&ArrayRef> = rbat2aref(&rbat, 0);
            let odtyp: Option<&DataType> = oaref.map(|a| a.data_type());
            let dtyp: &DataType = odtyp.unwrap_or(&DataType::Null);
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unable to get ints from the record batch; type: {dtyp}"),
            ));
        };
        let istat: IntsStat = IntsStat::from_arr(ints);
        sink(&istat)?;
    }
    Ok(())
}

pub fn rdr2ipc2ibat2stats2sink<R, S>(rdr: R, colix: usize, sink: S) -> Result<(), io::Error>
where
    R: BufRead,
    S: FnMut(&IntsStat) -> Result<(), io::Error>,
{
    let oproj: Option<Vec<usize>> = Some(vec![colix]);
    let rdr = StreamReader::try_new(rdr, oproj).map_err(io::Error::other)?;
    let ibat = rdr.map(|rslt| rslt.map_err(io::Error::other));
    ibat2stats2sink(ibat, 0, sink) // already projected
}

pub fn stdin2ipc2ibat2stats2sink<S>(colix: usize, sink: S) -> Result<(), io::Error>
where
    S: FnMut(&IntsStat) -> Result<(), io::Error>,
{
    rdr2ipc2ibat2stats2sink(io::stdin().lock(), colix, sink)
}
