use std::io;

pub fn decimal_key(unscaled: &str, scale: i64) -> io::Result<(String, i64)> {
    let (negative, digits) = match unscaled.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, unscaled.strip_prefix('+').unwrap_or(unscaled)),
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(io::Error::other("decimal coefficient is not an integer"));
    }
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Ok(("0".into(), 0));
    }
    let trailing_zeroes = digits
        .bytes()
        .rev()
        .take_while(|byte| *byte == b'0')
        .count();
    let digits = &digits[..digits.len() - trailing_zeroes];
    let scale = scale
        .checked_sub(i64::try_from(trailing_zeroes).map_err(io::Error::other)?)
        .ok_or_else(|| io::Error::other("decimal scale overflow"))?;
    Ok((
        if negative {
            format!("-{digits}")
        } else {
            digits.into()
        },
        scale,
    ))
}

pub fn decimal_readback_key(text: &str) -> io::Result<(String, i64)> {
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(index) => (
            &text[..index],
            text[index + 1..].parse::<i64>().map_err(io::Error::other)?,
        ),
        None => (text, 0),
    };
    let (negative, mantissa) = match mantissa.strip_prefix('-') {
        Some(mantissa) => (true, mantissa),
        None => (false, mantissa.strip_prefix('+').unwrap_or(mantissa)),
    };
    let (whole, fractional) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let coefficient = format!("{}{whole}{fractional}", if negative { "-" } else { "" });
    let scale = i64::try_from(fractional.len())
        .map_err(io::Error::other)?
        .checked_sub(exponent)
        .ok_or_else(|| io::Error::other("decimal readback exponent overflow"))?;
    decimal_key(&coefficient, scale)
}
