import pytest
from shape_calculator.src.shapes import Circle, Triangle, Shape

def test_circle_area():
    circle = Circle(5)
    assert round(circle.area(), 2) == 78.54

def test_invalid_circle_radius():
    with pytest.raises(ValueError):
        Circle(-5)

def test_triangle_area():
    triangle = Triangle(3, 4, 5)
    assert round(triangle.area(), 2) == 6.0

def test_triangle_invalid_sides():
    with pytest.raises(ValueError):
        Triangle(1, 2, 3)

def test_triangle_is_right_angled():
    triangle = Triangle(3, 4, 5)
    assert triangle.is_right_angled() == True

def test_shape_base_class_area():
    with pytest.raises(TypeError):
        Shape().area()
