"""Value comparison shared by resident semantic scenarios."""
import math

def equal_cell(a,b,is_float):
    if a==b:return True
    if a is None or b is None or not is_float:return False
    try:
        x,y=float(a),float(b)
        return x==y or (math.isnan(x) and math.isnan(y)) or (math.isfinite(x) and math.isfinite(y) and abs(x-y)<=1e-12*max(1,abs(y)))
    except ValueError:return False
