#[cfg(loom)]
#[cfg(test)]
mod loom_tests {
    // Evil hack to share CounterAddOp between
    // unit tests and integration tests.
    use left_right::Absorb;
    include!("../src/utilities.rs");

    use loom::thread;

    #[test]
    fn read_before_publish() {
        loom::model(|| {
            let (mut w, r) = left_right::new::<i32, _>();

            w.append(CounterAddOp(1));
            assert!(w.try_publish());

            let jh = thread::spawn(move || *r.enter().unwrap());

            w.publish();
            w.append(CounterAddOp(1));

            let val = jh.join().unwrap();

            assert_eq!(1, val);
        });
    }

    #[test]
    fn publish_and_try_publish_with_active_and_dropped_reader() {
        loom::model(|| {
            let (mut w, r) = left_right::new::<i32, _>();
            let r2 = r.clone();

            w.append(CounterAddOp(1));
            w.publish();

            let jh = thread::spawn(move || {
                let v1 = *r.enter().unwrap();
                let v2 = *r.enter().unwrap();
                drop(r);
                (v1, v2)
            });

            w.append(CounterAddOp(2));
            w.publish();
            let _ = w.try_publish();
            w.append(CounterAddOp(4));
            w.publish();

            let (v1, v2) = jh.join().unwrap();
            assert!(v1 <= v2);
            assert!(v1 >= 1 && v2 <= 7);
            assert_eq!(*r2.enter().unwrap(), 7);
            assert_eq!(*w.take(), 7);
        });
    }
}
