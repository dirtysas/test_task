from abc import ABC, abstractmethod
import math

class Shape(ABC):
    @abstractmethod
    def area(self) -> float:
        pass

class Circle(Shape):
    def __init__(self, radius):
        if not isinstance(radius, (int, float)) or radius < 0:
            raise ValueError("Радиус должен быть неотрицательным числом")
        self.radius = radius

    def area(self):
        return math.pi * self.radius ** 2

class Triangle(Shape):
    def __init__(self, a, b, c):
        if not all(isinstance(side, (int, float)) and side > 0 for side in (a, b, c)):
            raise ValueError("Все стороны должны быть положительными числами")
        if a + b <= c or a + c <= b or b + c <= a:
            raise ValueError("Недопустимые стороны треугольника")
        self.a = a
        self.b = b
        self.c = c

    def area(self):
        s = (self.a + self.b + self.c) / 2
        return math.sqrt(s * (s - self.a) * (s - self.b) * (s - self.c))

    def is_right_angled(self):
        sides = sorted([self.a, self.b, self.c])
        return (sides[0]**2 + sides[1]**2) == sides[2]**2

def calculate_area(shape: Shape):
    if not isinstance(shape, Shape):
        raise TypeError("Недопустимый объект фигуры")
    return shape.area()
